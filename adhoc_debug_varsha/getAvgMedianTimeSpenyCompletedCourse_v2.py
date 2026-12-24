"""
Enrolments made in the last 3 months: summary + time spent on completed courses.

Summary (printed):
  enrolments in last 3 months, completions, unique courses enrolled, unique courses completed

CSV (one row per course enrolled in the window; courses with no completions show 0s):
  content_id, content_name, content_duration_mins, enrolled_users, completed_users,
  average_time_spent_mins_completed_users, median_time_spent_mins_completed_users

Scope: MDO_ID = "<id>" for one organisation's users, or None for ALL users.
Enrolments = user_enrolment_df rows with enrolled_on in the last 3 months, content_type Course / Moderated Course.
Completed  = those enrolments with user_consumption_status = 'completed'.
Time spent = Druid END/Player events (object_id do_...), last 3 months, rolled up to the course
             (object_rollup_l1 = course, or a resource of the course via content_resource_df).
Average / median = over users who COMPLETED the course and have telemetry time (> 0).

Plug your DataFrame reads into load_inputs() and run:
    python3 recent_enrolments_course_time.py
"""
import findspark

findspark.init()

import shutil
import sys
from pathlib import Path
from datetime import date, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.append(str(Path(__file__).resolve().parents[2]))
from dfutil.utils import utils
from jobs.config import get_environment_config
from jobs.default_config import create_config

import os
import time
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import (col, lit, coalesce, when, expr, format_string, date_format, current_timestamp, to_date, from_json, explode_outer, greatest, size, min as F_min, max as F_max, count)
from pyspark.sql.types import (LongType, DoubleType, DateType)
from datetime import datetime

from dfutil.content import contentDFUtil
from dfutil.enrolment import enrolmentDFUtil
from dfutil.dfexport import dfexportutil
from util import schemas

MDO_ID = None                        # None = all users on the platform (or an mdo_id to limit to one org)
MONTHS_BACK = 3
COURSE_TYPES = ["Course", "Moderated Course"]
DRUID_USERS_PER_QUERY = 500
DRUID_ROW_LIMIT = 5000000            # rows per Druid query; a window that hits it is split and re-queried
MIN_WINDOW_HOURS = 6                 # smallest window when splitting
OUT_DIR = f"/tmp/recent_enrolments_course_time_{MDO_ID or 'all'}"
TEL_TMP_DIR = f"/tmp/recent_enrolments_course_time_{MDO_ID or 'all'}_telemetry_tmp"   # per-window results on disk

# ------------------------------------------------------------------ inputs
def load_inputs(spark, config):
    """Return the 5 DataFrames. Replace with however you already read them in your jobs."""
    user_df = spark.read.parquet("/home/analytics/pyspark/warehouse/user_detail")
    user_enrolment_df = spark.read.parquet("/home/analytics/pyspark/warehouse/user_enrolments")
   # raw_content_enrolment_df = spark.read.parquet("/home/analytics/pyspark/data-res/pq_files/cache_pq/enrolment")
   # hierarchy_df = spark.read.parquet("/home/analytics/pyspark/output/computed/content-hierarchy-select").withColumnRenamed("identifier", "courseID")
    content_resource_df  = spark.read.parquet(f"/home/analytics/pyspark/warehouse/content_resource")
    content_df = spark.read.parquet("/home/analytics/pyspark/warehouse/content").filter(col("content_type").isin(["Course", "Moderated Course"])).cache()
    return user_df, user_enrolment_df, content_df, content_resource_df


# ------------------------------------------------------------------ helpers
def hhmmss_to_mins(c):
    """'hh:mm:ss' (also 'mm:ss' or plain seconds) -> minutes; empty/invalid -> null."""
    parts = F.split(F.trim(F.col(c)), ":")
    n = F.size(parts)
    p = lambda i: F.coalesce(parts.getItem(i).cast("double"), F.lit(0.0))
    secs = (F.when(n == 3, p(0) * 3600 + p(1) * 60 + p(2))
             .when(n == 2, p(0) * 60 + p(1))
             .when(n == 1, F.col(c).cast("double")))
    return F.when(F.col(c).isNull() | (F.trim(F.col(c)) == ""), F.lit(None)).otherwise(secs / 60)


def months_ago(d, months):
    m = d.month - months
    y = d.year + (m - 1) // 12
    m = (m - 1) % 12 + 1
    return d.replace(year=y, month=m, day=min(d.day, 28))


def month_windows(start, end):
    out, cur = [], start
    while cur < end:
        nxt = min((cur.replace(day=1) + timedelta(days=32)).replace(day=1), end)
        out.append((cur.isoformat(), nxt.isoformat()))
        cur = nxt
    return out


def week_windows(start, end):
    out, cur = [], start
    while cur < end:
        nxt = min(cur + timedelta(days=7), end)
        out.append((cur.isoformat(), nxt.isoformat()))
        cur = nxt
    return out


def read_druid_time_spent(spark, druid_host, start, end, user_ids=None, relevant_ids=None):
    """Seconds per (object_rollup_l1, actor_id), content-player events only.
    user_ids=None -> all users, queried week by week; a window that hits DRUID_ROW_LIMIT is split in half
    and re-queried (down to MIN_WINDOW_HOURS), so no rows are silently cut off.
    user_ids given -> month by month, in chunks of DRUID_USERS_PER_QUERY users."""
    if user_ids is not None:
        windows = month_windows(start, end)
        chunks = [user_ids[i:i + DRUID_USERS_PER_QUERY] for i in range(0, len(user_ids), DRUID_USERS_PER_QUERY)]
    else:
        windows = week_windows(start, end)
        chunks = [None]
    windows = [(datetime.fromisoformat(a), datetime.fromisoformat(b)) for a, b in windows]
    print(f"Druid: {len(windows)} windows x {len(chunks)} quer(y/ies) per window", flush=True)

    # each window is filtered to relevant course/resource ids and written to disk right away,
    # so memory does not grow with the number of windows
    shutil.rmtree(TEL_TMP_DIR, ignore_errors=True)
    written = {"windows": 0, "rows": 0}

    def fetch(w_start, w_end, chunk):
        actor_filter = "" if chunk is None else \
            "AND actor_id IN (" + ", ".join(f"'{u}'" for u in chunk) + ")"
        query = f"""
            SELECT object_rollup_l1 AS object_id, actor_id, SUM(edata_duration) AS time_spent
            FROM "telemetry-events-syncts"
            WHERE eid = 'END' AND edata_type = 'Player'
              AND object_rollup_l1 IS NOT NULL AND object_rollup_l1 <> ''
              AND object_id LIKE 'do_%'
              {actor_filter}
              AND __time >= TIMESTAMP '{w_start:%Y-%m-%d %H:%M:%S}'
              AND __time <  TIMESTAMP '{w_end:%Y-%m-%d %H:%M:%S}'
            GROUP BY object_rollup_l1, actor_id
        """
        label = f"{w_start:%Y-%m-%d %H:%M} → {w_end:%Y-%m-%d %H:%M}"
        try:
            df = utils.druidDFOption(query, druid_host, limit=DRUID_ROW_LIMIT, spark=spark)
        except Exception as e:
            print(f"  ⚠️  {label} failed: {e}", flush=True)
            return
        if df is None:
            return
        n = df.count()
        if n >= DRUID_ROW_LIMIT and (w_end - w_start) > timedelta(hours=MIN_WINDOW_HOURS):
            mid = w_start + (w_end - w_start) / 2
            print(f"  ↪  {label}: {n:,} rows hit the limit, splitting in two", flush=True)
            fetch(w_start, mid, chunk)
            fetch(mid, w_end, chunk)
            return
        if n >= DRUID_ROW_LIMIT:
            print(f"  ⚠️  {label}: still at the row limit at {MIN_WINDOW_HOURS}h windows - incomplete", flush=True)
        part = df.select(F.col("object_id").cast("string"),
                         F.col("actor_id").cast("string"),
                         F.col("time_spent").cast("double"))
        if relevant_ids is not None:
            part = part.join(F.broadcast(relevant_ids), "object_id", "left_semi")
        part = part.cache()
        kept = part.count()
        part.write.mode("append").parquet(TEL_TMP_DIR)
        part.unpersist()
        written["rows"] += kept
        written["windows"] += 1
        print(f"  ✓  {label}: {n:,} rows from Druid, {kept:,} kept", flush=True)

    for w_start, w_end in windows:
        for chunk in chunks:
            fetch(w_start, w_end, chunk)

    if not written["windows"]:
        return None
    print(f"Druid: {written['windows']} windows written, {written['rows']:,} relevant rows", flush=True)
    return (spark.read.parquet(TEL_TMP_DIR)
            .groupBy("object_id", "actor_id").agg(F.sum("time_spent").alias("time_spent")))


# ------------------------------------------------------------------ main
def main():
    spark = (SparkSession.builder.appName("Recent enrolments course time")
             .config("spark.driver.memory", "100g")
             .config("spark.driver.maxResultSize", "4g")
             .config("spark.sql.shuffle.partitions", "200")
             .getOrCreate())
    config = create_config(get_environment_config())
    user_df, user_enrolment_df, content_df, content_resource_df = load_inputs(spark, config)

    end = date.today()
    start = months_ago(end, MONTHS_BACK)
    print(f"Window: {start} → {end} | scope: {MDO_ID or 'ALL users'}", flush=True)

    # 1. enrolments in the window, courses only
    courses = (content_df.filter(F.col("content_type").isin(COURSE_TYPES))
               .select("content_id", "content_name",
                       hhmmss_to_mins("content_duration").alias("content_duration_mins"))
               .dropDuplicates(["content_id"]))

    enrol = (user_enrolment_df
             .filter(F.to_date("enrolled_on") >= F.lit(start.isoformat()).cast("date"))
             .select("user_id", "content_id",
                     (F.lower(F.trim("user_consumption_status")) == "completed").alias("is_completed"))
             .dropDuplicates(["user_id", "content_id"]))

    user_ids = None
    if MDO_ID:
        users = user_df.filter(F.col("mdo_id") == MDO_ID).select("user_id").distinct()
        enrol = enrol.join(F.broadcast(users), "user_id")
        user_ids = [r.user_id for r in users.collect()]
        print(f"Users in MDO: {len(user_ids):,}", flush=True)

    enrol = enrol.join(courses.select("content_id"), "content_id").cache()

    # 2. summary
    s = enrol.agg(
        F.count("*").alias("enrolments"),
        F.sum(F.col("is_completed").cast("int")).alias("completions"),
        F.countDistinct("content_id").alias("courses_enrolled"),
        F.countDistinct(F.when(F.col("is_completed"), F.col("content_id"))).alias("courses_completed"),
        F.countDistinct("user_id").alias("users"),
    ).first()

    # 3. time spent per completed user+course
    completed = enrol.filter("is_completed").select("user_id", "content_id").cache()
    completed_courses = completed.select("content_id").distinct()
    course_res = (content_resource_df.select("content_id", "resource_id")
                  .filter(F.col("resource_id").isNotNull()).dropDuplicates()
                  .join(F.broadcast(completed_courses), "content_id"))

    # only rows for completed courses (or their resources) are kept from Druid
    relevant_ids = (completed_courses.select(F.col("content_id").alias("object_id"))
                    .unionByName(course_res.select(F.col("resource_id").alias("object_id")))
                    .distinct().cache())
    print(f"Relevant course/resource ids for telemetry: {relevant_ids.count():,}", flush=True)
    tel = read_druid_time_spent(spark, config.sparkDruidRouterHost, start, end, user_ids, relevant_ids)
    if tel is None:
        print("⚠️  no Druid data - time columns will be empty", flush=True)
        per_user = completed.withColumn("time_spent", F.lit(None).cast("double"))
    else:
        tel = tel.withColumnRenamed("actor_id", "user_id")
        direct = tel.withColumnRenamed("object_id", "content_id")
        via_res = (tel.join(course_res.withColumnRenamed("resource_id", "object_id"), "object_id")
                   .select("content_id", "user_id", "time_spent"))
        per_user = (direct.unionByName(via_res)
                    .join(completed, ["user_id", "content_id"])            # completed users only
                    .groupBy("user_id", "content_id")
                    .agg(F.sum("time_spent").alias("time_spent")))
        per_user = completed.join(per_user, ["user_id", "content_id"], "left")

    # 4. per completed course: average + median over completers with time > 0
    mins = F.col("time_spent") / 60
    has_time = F.col("time_spent") > 0
    enrolled_per_course = enrol.groupBy("content_id").agg(F.countDistinct("user_id").alias("enrolled_users"))
    completed_stats = (per_user.groupBy("content_id")
                       .agg(F.count("*").alias("completed_users"),
                            F.round(F.avg(F.when(has_time, mins)), 2).alias("average_time_spent_mins_completed_users"),
                            F.round(F.percentile_approx(F.when(has_time, mins), 0.5, 10000), 2)
                             .alias("median_time_spent_mins_completed_users")))
    # every course enrolled in the window; courses with no completions get 0s
    result = (enrolled_per_course
              .join(completed_stats, "content_id", "left")
              .na.fill(0, subset=["completed_users"])
              .na.fill(0.0, subset=["average_time_spent_mins_completed_users",
                                    "median_time_spent_mins_completed_users"])
              .join(courses, "content_id")
              .select("content_id", "content_name", F.round("content_duration_mins", 2).alias("content_duration_mins"),
                      "enrolled_users", "completed_users",
                      "average_time_spent_mins_completed_users", "median_time_spent_mins_completed_users")
              .orderBy(F.desc("completed_users"), F.desc("enrolled_users")))

    result.show(20, truncate=False)
    result.coalesce(1).write.mode("overwrite").option("header", True).csv(OUT_DIR)
    print(f"Written: {OUT_DIR}", flush=True)

    print("\n================ SUMMARY ================")
    print(f"Scope                          : {MDO_ID or 'ALL users'}")
    print(f"Window                         : {start} → {end}")
    print(f"Users with enrolments          : {s.users:,}")
    print(f"Enrolments in last 3 months    : {s.enrolments:,}")
    print(f"Completions                    : {s.completions or 0:,}")
    print(f"Unique courses enrolled        : {s.courses_enrolled:,}")
    print(f"Unique courses completed       : {s.courses_completed:,}")
    print("=========================================", flush=True)
    shutil.rmtree(TEL_TMP_DIR, ignore_errors=True)
    spark.stop()


if __name__ == "__main__":
    main()

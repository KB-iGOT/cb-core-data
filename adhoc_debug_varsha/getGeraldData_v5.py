"""
Course progress + actual time spent, for every user of ONE MDO.

Output (one row per user per enrolled Course):
  user_id, content_id, content_name, content_duration_mins, enrolled_on, completed_on,
  number_of_resources, completion_status,
  number_of_resources_completed, completion_percentage, actual_time_spent_last_3_months_mins

Logic
  users        user_df where mdo_id = MDO_ID
  enrolments   user_enrolment_df for those users, only content_df.content_type = 'Course'
  resources    content_resource_df: number of distinct resources per course
  completed    raw_content_enrolment_df.contentstatus + lang_contentstatus (all languages)
               (resource -> 2 completed / 1 in progress); best status per resource;
               counts resources with status 2 that belong to the course
  % complete   completed / number_of_resources * 100
  time spent   Druid END/Player events of these users, last 3 months, month by month.
               only content-player events (object_id do_...); page-level ENDs are skipped.
               object_rollup_l1 is usually the course itself, but can be a resource of the course:
               - rollup = course id   -> counted for that course
               - rollup = resource id -> mapped to its course(s) via content_resource_df
               only courses the user is enrolled in are kept, then everything is summed per user+course.
  completion_status = user_enrolment_df.user_consumption_status (not-started / in-progress / completed)

Plug your DataFrame reads into load_inputs() and run:
    python3 mdo_course_progress_time_spent.py
"""
import findspark

findspark.init()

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

MDO_ID = "013550223392186368995"
MONTHS_BACK = 3
DRUID_USERS_PER_QUERY = 500          # actor_id IN (...) chunk size, keeps each Druid query small
OUT_DIR = f"/tmp/mdo_course_progress_{MDO_ID}"


# ------------------------------------------------------------------ inputs
def load_inputs(spark, config):
    """Return the 5 DataFrames. Replace with however you already read them in your jobs."""
    user_df = spark.read.parquet("/home/analytics/pyspark/warehouse/user_detail")
    user_enrolment_df = spark.read.parquet("/home/analytics/pyspark/warehouse/user_enrolments")
    raw_content_enrolment_df = spark.read.parquet("/home/analytics/pyspark/data-res/pq_files/cache_pq/enrolment")
    hierarchy_df = spark.read.parquet("/home/analytics/pyspark/output/computed/content-hierarchy-select").withColumnRenamed("identifier", "courseID")
    content_resource_df  = spark.read.parquet(f"/home/analytics/pyspark/warehouse/content_resource")
    content_df = spark.read.parquet("/home/analytics/pyspark/warehouse/content").filter(col("content_type").isin(["Course", "Moderated Course"])).cache()
    return user_df, user_enrolment_df, content_df, content_resource_df, raw_content_enrolment_df


def hhmmss_to_mins(c):
    """'hh:mm:ss' (also 'mm:ss' or plain seconds) -> minutes as double; empty/invalid -> null."""
    parts = F.split(F.trim(F.col(c)), ":")
    n = F.size(parts)
    p = lambda i: F.coalesce(parts.getItem(i).cast("double"), F.lit(0.0))
    secs = (F.when(n == 3, p(0) * 3600 + p(1) * 60 + p(2))
             .when(n == 2, p(0) * 60 + p(1))
             .when(n == 1, F.col(c).cast("double")))
    return F.when(F.col(c).isNull() | (F.trim(F.col(c)) == ""), F.lit(None)).otherwise(secs / 60)


# ------------------------------------------------------------------ druid
def month_windows(start, end):
    """[(start, next_month_start), ..., (.., end)] as 'YYYY-MM-DD' strings."""
    out, cur = [], start
    while cur < end:
        nxt = (cur.replace(day=1) + timedelta(days=32)).replace(day=1)
        nxt = min(nxt, end)
        out.append((cur.isoformat(), nxt.isoformat()))
        cur = nxt
    return out


def read_druid_time_spent(spark, druid_host, user_ids, start, end):
    """Seconds spent per (object_rollup_l1, actor_id) for the given users, month by month."""
    windows = month_windows(start, end)
    chunks = [user_ids[i:i + DRUID_USERS_PER_QUERY] for i in range(0, len(user_ids), DRUID_USERS_PER_QUERY)]
    print(f"Druid: {len(windows)} monthly windows x {len(chunks)} user chunks", flush=True)

    dfs = []
    for w_start, w_end in windows:
        for i, chunk in enumerate(chunks, 1):
            ids = ", ".join(f"'{u}'" for u in chunk)
            query = f"""
                SELECT object_rollup_l1 AS object_id, actor_id,
                       SUM(edata_duration) AS time_spent
                FROM "telemetry-events-syncts"
                WHERE eid = 'END' AND edata_type = 'Player'
                  AND object_rollup_l1 IS NOT NULL AND object_rollup_l1 <> ''
                  AND object_id LIKE 'do_%'          -- content players only; skips page-level ENDs
                                                     -- (/viewer/video/:resourceId, /home, ...) that repeat the same time
                  AND actor_id IN ({ids})
                  AND __time >= '{w_start}' AND __time < '{w_end}'
                GROUP BY object_rollup_l1, actor_id
            """
            try:
                df = utils.druidDFOption(query, druid_host, limit=5000000, spark=spark)
                if df is not None:
                    dfs.append(df.select(F.col("object_id").cast("string"),
                                         F.col("actor_id").cast("string"),
                                         F.col("time_spent").cast("double")))
            except Exception as e:
                print(f"  ⚠️  {w_start} → {w_end} chunk {i}/{len(chunks)} failed: {e}", flush=True)
        print(f"  done {w_start} → {w_end}", flush=True)

    if not dfs:
        print("⚠️  no Druid data fetched", flush=True)
        return None
    out = dfs[0]
    for d in dfs[1:]:
        out = out.unionByName(d)
    return out.groupBy("object_id", "actor_id").agg(F.sum("time_spent").alias("time_spent"))


# ------------------------------------------------------------------ main
def main():
    spark = (SparkSession.builder.appName(f"MDO course progress {MDO_ID}")
             .config("spark.driver.memory", "16g")
             .config("spark.sql.shuffle.partitions", "64")
             .getOrCreate())
    config = create_config(get_environment_config())
    user_df, user_enrolment_df, content_df, content_resource_df, raw_enrol_df = load_inputs(spark, config)

    # 1. users of the MDO (small -> broadcast everywhere)
    users = user_df.filter(F.col("mdo_id") == MDO_ID).select("user_id").distinct().cache()
    user_ids = [r.user_id for r in users.collect()]
    print(f"Users in {MDO_ID}: {len(user_ids):,}", flush=True)

    # 2. courses only
    courses = (content_df.filter(F.col("content_type") == "Course")
               .select("content_id", "content_name",
                       hhmmss_to_mins("content_duration").alias("content_duration_mins"))
               .dropDuplicates(["content_id"]))

    # 3. enrolments of these users in courses
    enrol = (user_enrolment_df.join(F.broadcast(users), "user_id")
             .select("user_id", "content_id", F.col("user_consumption_status").alias("completion_status"),
                     "enrolled_on", F.col("first_certificate_generated_on").alias("completed_on"))
             .dropDuplicates(["user_id", "content_id"])
             .join(courses, "content_id")
             .cache())
    print(f"Course enrolments: {enrol.count():,}", flush=True)

    # 4. resources per course (only courses that appear in these enrolments)
    enrolled_courses = enrol.select("content_id").distinct()
    course_res = (content_resource_df.select("content_id", "resource_id")
                  .filter(F.col("resource_id").isNotNull())
                  .dropDuplicates()
                  .join(F.broadcast(enrolled_courses), "content_id")
                  .cache())
    res_count = course_res.groupBy("content_id").agg(F.countDistinct("resource_id").alias("number_of_resources"))

    # 5. completed resources per user+course (status 2 in contentstatus, resource must belong to the course)
    # progress lives in contentstatus (older records) and/or lang_contentstatus (per language, newer records):
    # take both, all languages, and keep the best status per resource (2 = completed in any language)
    raw = (raw_enrol_df
           .select(F.col("userid").alias("user_id"), F.col("courseid").alias("content_id"),
                   "contentstatus", "lang_contentstatus")
           .join(F.broadcast(users), "user_id"))
    from_plain = raw.select("user_id", "content_id",
                            F.explode("contentstatus").alias("resource_id", "res_status"))
    from_lang = (raw.select("user_id", "content_id",
                            F.explode("lang_contentstatus").alias("language", "res_map"))
                 .select("user_id", "content_id", F.explode("res_map").alias("resource_id", "res_status")))
    completed = (from_plain.unionByName(from_lang)
                 .groupBy("user_id", "content_id", "resource_id")
                 .agg(F.max("res_status").alias("res_status"))
                 .filter(F.col("res_status") == 2)
                 .join(course_res, ["content_id", "resource_id"])
                 .groupBy("user_id", "content_id")
                 .agg(F.countDistinct("resource_id").alias("number_of_resources_completed")))

    # 6. time spent from telemetry, rolled up to user+course
    end = date.today()
    m = end.month - MONTHS_BACK                                   # same day, MONTHS_BACK months earlier
    y = end.year + (m - 1) // 12
    m = (m - 1) % 12 + 1
    start = end.replace(year=y, month=m, day=min(end.day, 28))
    print(f"Telemetry window: {start} → {end}", flush=True)
    tel = read_druid_time_spent(spark, config.sparkDruidRouterHost, user_ids, start, end)

    if tel is None:
        time_spent = enrol.select("user_id", "content_id").withColumn("time_spent", F.lit(None).cast("double"))
    else:
        tel = tel.withColumnRenamed("actor_id", "user_id").cache()
        # (a) rollup id is the course itself
        direct = tel.withColumnRenamed("object_id", "content_id")
        # (b) rollup id is a resource of the course
        via_res = (tel.join(course_res.withColumnRenamed("resource_id", "object_id"), "object_id")
                   .select("content_id", "user_id", "time_spent"))
        time_spent = (direct.unionByName(via_res)
                      .join(enrol.select("user_id", "content_id"), ["user_id", "content_id"])   # enrolled only
                      .groupBy("user_id", "content_id")
                      .agg(F.sum("time_spent").alias("time_spent")))

    # 7. final
    result = (enrol
              .join(res_count, "content_id", "left")
              .join(completed, ["user_id", "content_id"], "left")
              .join(time_spent, ["user_id", "content_id"], "left")
              .withColumn("number_of_resources", F.coalesce("number_of_resources", F.lit(0)))
              .withColumn("number_of_resources_completed", F.coalesce("number_of_resources_completed", F.lit(0)))
              .withColumn("completion_percentage",
                          F.when(F.col("number_of_resources") > 0,
                                 F.round(F.col("number_of_resources_completed") * 100.0
                                         / F.col("number_of_resources"), 2)).otherwise(F.lit(0.0)))
              .withColumn("actual_time_spent_last_3_months_mins",
                          F.round(F.coalesce("time_spent", F.lit(0.0)) / 60, 2))
              .select("user_id", "content_id", "content_name",
                      F.round("content_duration_mins", 2).alias("content_duration_mins"),
                      "enrolled_on", "completed_on",
                      "number_of_resources", "completion_status", "number_of_resources_completed",
                      "completion_percentage", "actual_time_spent_last_3_months_mins")
              .orderBy("user_id", "content_id")
              .cache())

    result.show(20, truncate=False)
    result.coalesce(1).write.mode("overwrite").option("header", True).csv(OUT_DIR)
    print(f"Written: {OUT_DIR}", flush=True)

    # ---- summary
    done = F.lower(F.trim(F.col("completion_status"))) == "completed"
    s = result.agg(
        F.countDistinct("user_id").alias("users_enrolled"),
        F.count("*").alias("enrolments"),
        F.sum(done.cast("int")).alias("completions"),
        F.countDistinct("content_id").alias("courses_enrolled"),
        F.countDistinct(F.when(done, F.col("content_id"))).alias("courses_completed"),
    ).first()
    print("\n================ SUMMARY ================")
    print(f"MDO                                : {MDO_ID}")
    print(f"Total users in MDO                 : {len(user_ids):,}")
    print(f"Users with at least 1 course       : {s.users_enrolled:,}")
    print(f"Total course enrolments            : {s.enrolments:,}")
    print(f"Total completions                  : {s.completions or 0:,}")
    print(f"Unique courses enrolled            : {s.courses_enrolled:,}")
    print(f"Unique courses completed (by >= 1) : {s.courses_completed:,}")
    print("=========================================", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()

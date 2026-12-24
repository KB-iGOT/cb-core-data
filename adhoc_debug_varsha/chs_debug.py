"""
chs_diagnostics.py — find out why ratings / sentiment / time spent / red flag
came out zero or wrong in the CHS extracts. Read-only: writes nothing.

Run from the same folder as chs-report.py:
    python chs_diagnostics.py --ref-date 2026-11-01
"""
import findspark
findspark.init()

import argparse
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

try:
    sys.path.append(str(Path(__file__).resolve().parents[2]))
except IndexError:
    sys.path.append(str(Path(__file__).resolve().parent))
from constants.ParquetFileConstants import ParquetFileConstants  # noqa: E402
from jobs.config import get_environment_config                   # noqa: E402
from jobs.default_config import create_config                    # noqa: E402

DRUID_LIMIT = 5000000
WAREHOUSE = "/home/analytics/pyspark/warehouse"
SENTIMENT_PATHS = [
    "/home/analytics/pyspark/data_res/pq_files/cache_pq/feedback_sentiment",   # used by health job + chs-report (data_RES, underscore)
    "/home/analytics/pyspark/data-res/pq_files/cache_pq/feedback_sentiment",   # same with hyphen (like every other cache_pq path)
    "/home/analytics/pyspark/jobs/stage-2/sentiment_analysis/content_scores.parquet",  # used by the combined CSV script
]


def hdr(t):
    print("\n" + "=" * 90 + f"\n  {t}\n" + "=" * 90)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ref-date", default="2026-11-01")
    ref = datetime.strptime(ap.parse_args().ref_date, "%Y-%m-%d").date()
    calc_month = ref.replace(day=1)
    lme = calc_month - timedelta(days=1)
    lms = lme.replace(day=1)
    tms = ((lms - timedelta(days=1)).replace(day=1) - timedelta(days=1)).replace(day=1)
    print(f"Ref {ref} | window {tms} → {lme}")

    spark = SparkSession.builder.appName("chs_diagnostics") \
        .config("spark.driver.memory", "50g").config("spark.executor.memory", "50g") \
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    config = create_config(get_environment_config())

    # ── 1. SENTIMENT ─────────────────────────────────────────────────────────
    hdr("1. SENTIMENT — which path exists?")
    for p in SENTIMENT_PATHS:
        print(f"  {'✅ EXISTS ' if os.path.exists(p) else '❌ missing'}  {p}")
        if os.path.exists(p):
            try:
                df = spark.read.parquet(p) if p.endswith(".parquet") else \
                    spark.read.option("header", "true").option("inferSchema", "true").csv(p)
                print(f"     columns={df.columns} rows={df.count():,}")
                df.show(3, truncate=False)
            except Exception as e:
                print(f"     ⚠️  could not read: {e}")

    # ── 2. RATINGS ───────────────────────────────────────────────────────────
    hdr("2. RATINGS — old date-string filter vs decoded timeuuid filter")
    r = spark.read.parquet(ParquetFileConstants.RATING_PARQUET_FILE)
    old = r.filter((F.col("updatedon") >= F.lit(str(lms))) & (F.col("updatedon") <= F.lit(str(lme)))).count()
    print(f"  OLD filter (updatedon between '{lms}' and '{lme}' as strings): {old:,} rows")
    parts = F.split(F.lower(F.col("updatedon")), "-")
    ticks = F.conv(F.concat(F.substring(parts.getItem(2), 2, 3), parts.getItem(1), parts.getItem(0)), 16, 10).cast("long")
    r = r.withColumn("rating_ts", ((ticks - F.lit(122192928000000000)) / F.lit(1e7)).cast("timestamp"))
    win = r.filter((F.to_date("rating_ts") >= F.lit(str(tms))) & (F.to_date("rating_ts") <= F.lit(str(lme))))
    stats = win.groupBy("activityid").agg(F.count("*").alias("n"),
                                          F.count(F.when(F.col("rating") <= 2, 1)).alias("low"))
    flags = stats.filter((F.col("n") * 0.05 > 20) & (F.col("low") >= 20)).count()
    print(f"  NEW filter (decoded date {tms} → {lme}): {win.count():,} rows, "
          f"{stats.count():,} courses, red-flag courses = {flags:,}")

    # ── 3. TIME SPENT (Druid) ────────────────────────────────────────────────
    hdr("3. TIME SPENT — Druid truncation, negative durations, content_duration format")
    from dfutil.utils import utils
    cur = datetime.combine(tms, datetime.min.time())
    end = datetime.combine(calc_month, datetime.min.time())
    while cur < end:
        nxt = (cur.replace(year=cur.year + 1, month=1) if cur.month == 12 else cur.replace(month=cur.month + 1))
        a, b = cur.strftime("%Y-%m-%d"), min(nxt, end).strftime("%Y-%m-%d")
        q_rows = f"""
            SELECT object_rollup_l1 AS content_id, actor_id, SUM(edata_duration) AS t
            FROM "telemetry-events-syncts"
            WHERE eid='END' AND edata_type='Player' AND object_rollup_l1 IS NOT NULL
              AND object_rollup_l1 <> '' AND __time >= '{a}' AND __time < '{b}'
            GROUP BY object_rollup_l1, actor_id"""
        q_neg = f"""
            SELECT COUNT(*) AS events,
                   SUM(CASE WHEN edata_duration < 0 THEN 1 ELSE 0 END) AS negative_events,
                   SUM(CASE WHEN edata_duration = 0 THEN 1 ELSE 0 END) AS zero_events,
                   MIN(edata_duration) AS min_dur, MAX(edata_duration) AS max_dur
            FROM "telemetry-events-syncts"
            WHERE eid='END' AND edata_type='Player' AND object_rollup_l1 IS NOT NULL
              AND object_rollup_l1 <> '' AND __time >= '{a}' AND __time < '{b}'"""
        try:
            df = utils.druidDFOption(q_rows, config.sparkDruidRouterHost, limit=DRUID_LIMIT, spark=spark)
            n = df.count() if df is not None else 0
            neg_pairs = df.filter(F.col("t") < 0).count() if df is not None else 0
            print(f"  {a} → {b}: rows={n:,} {'❌ HIT LIMIT — data truncated!' if n >= DRUID_LIMIT else '✅ under limit'}"
                  f" | (course,user) pairs with negative total={neg_pairs:,}")
            s = utils.druidDFOption(q_neg, config.sparkDruidRouterHost, limit=10, spark=spark)
            if s is not None:
                s.show(truncate=False)
        except Exception as e:
            print(f"  {a} → {b}: ⚠️ failed: {e}")
        cur = nxt

    content = spark.read.parquet(f"{WAREHOUSE}/content") \
        .filter(F.col("content_type").isin(["Course", "Moderated Course"]) &
                F.col("content_status").isin("Live", "LIVE"))
    print("  content_duration format (expected HH:MM:SS):")
    content.withColumn("n_parts", F.size(F.split("content_duration", ":"))) \
        .groupBy("n_parts").agg(F.count("*").alias("courses"), F.first("content_duration").alias("example")) \
        .orderBy("n_parts").show(truncate=False)
    print(f"  live courses with null/empty content_duration: "
          f"{content.filter(F.col('content_duration').isNull() | (F.col('content_duration') == '')).count():,}")

    spark.stop()


if __name__ == "__main__":
    main()

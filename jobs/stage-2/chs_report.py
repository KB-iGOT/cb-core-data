"""
chs-report.py — Monthly Content Health Score (CHS) report  (standalone)

Computes CHS for BOTH populations with the same 6-metric formula as
ContentHealthMetricsModel — no Redis, no Postgres, no parquet dependency:
  • Non-SCORM: Live non-SCORM courses published ≥ 90 days before the ref date
  • SCORM    : Live SCORM courses published ≥ 90 days before the ref date
Each population is scored against its own rating mean/SD (as in the health job).
Druid time-spent is fetched ONCE and shared by both populations.

Reference date = today (run on the 1st), or --ref-date YYYY-MM-DD.

Usage:
    python chs-report.py                       # as of today
    python chs-report.py --ref-date 2026-12-01

Output: /home/analytics/pyspark/output/chs_report/<YYYY-MM>/
    chs_non_scorm_scores.csv
    chs_scorm_scores.csv
Terminal:
    live-course breakdown, eligibility metrics, Poor/Average/Good bands,
    and CHS ≤61 / 61–79 / ≥80 counts — for both SCORM and Non-SCORM
"""
import findspark
findspark.init()

import argparse
import glob
import os
import shutil
import sys
from datetime import datetime, timedelta
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, ArrayType, DoubleType, IntegerType
)

# =============================================================================
# CONFIG
# =============================================================================
WAREHOUSE        = "/home/analytics/pyspark/warehouse"
CACHE_PQ         = "/home/analytics/pyspark/data-res/pq_files/cache_pq"
CONTENT_PATH     = f"{WAREHOUSE}/content"
CONSUMPTION_PATH = f"{CACHE_PQ}/consumption_v2"
SENTIMENT_PATH   = "/home/analytics/pyspark/jobs/stage-2/sentiment_analysis/content_scores.parquet"  # content_id, score (1-5)
OUTPUT_ROOT      = "/home/analytics/pyspark/output/chs_report"

try:
    _DEFAULT_PROJECT_ROOT = str(Path(__file__).resolve().parents[2])
except IndexError:
    _DEFAULT_PROJECT_ROOT = str(Path(__file__).resolve().parent)
PROJECT_ROOT = os.environ.get("CHS_REPORT_PROJECT_ROOT", _DEFAULT_PROJECT_ROOT)
if PROJECT_ROOT not in sys.path:
    sys.path.append(PROJECT_ROOT)

from constants.ParquetFileConstants import ParquetFileConstants  # noqa: E402
from jobs.config import get_environment_config                   # noqa: E402
from jobs.default_config import create_config                    # noqa: E402

# ── Weights (identical to ContentHealthMetricsModel) ──────────────────────────
W_COMPLETION  = 5
W_DROPOFF     = 15
W_AVG_RATING  = 10
W_RESOURCE    = 10
W_SENTIMENT   = 10
W_TIME_SPENT  = 10
D_DYNAMIC_MAX = 50
D_STATIC_MAX  = 10
ELIGIBLE_DAYS = 90

RUN_DIR = None


# =============================================================================
# HELPERS
# =============================================================================
def banner(title):
    print("\n" + "=" * 100)
    print(f"  {title}")
    print("=" * 100)


def sub(title):
    print(f"\n── {title} " + "─" * max(0, 90 - len(title)))


def csv_safe(df: DataFrame) -> DataFrame:
    for name, t in df.dtypes:
        if t == "array<string>":
            df = df.withColumn(name, F.concat_ws(",", F.col(name)))
        elif t.startswith(("array", "map", "struct")):
            df = df.withColumn(name, F.to_json(F.col(name)))
    return df


def write_csv(df: DataFrame, name: str):
    out_dir = os.path.join(RUN_DIR, f"_{name}")
    (csv_safe(df).coalesce(1).write.mode("overwrite")
        .option("header", True).option("quoteAll", True)
        .option("quote", '"').option("escape", '"')
        .csv(out_dir))
    parts = glob.glob(os.path.join(out_dir, "part-*.csv"))
    if parts:
        final = os.path.join(RUN_DIR, f"{name}.csv")
        shutil.move(parts[0], final)
        shutil.rmtree(out_dir, ignore_errors=True)
        print(f"  ↳ CSV written: {final}")
    else:
        print(f"  ↳ CSV written (dir): {out_dir}")


def add_band(df: DataFrame, score_col="total_health_score", band_col="band") -> DataFrame:
    c = F.col(score_col)
    return df.withColumn(band_col,
                         F.when(c.isNull(), "No score")
                          .when(c <= 40, "Poor (0-40)")
                          .when(c <= 70, "Average (41-70)")
                          .otherwise("Good (71-100)"))


def print_chs_thresholds(df: DataFrame, kind: str):
    """CHS ≤61 / 61–79 / ≥80 counts (decimals: 61 < x < 80 is the middle band)."""
    c = F.col("total_health_score")
    r = df.agg(
        F.count(c).alias("total"),
        F.count(F.when(c <= 61, 1)).alias("low"),
        F.count(F.when((c > 61) & (c < 80), 1)).alias("mid"),
        F.count(F.when(c >= 80, 1)).alias("high"),
    ).first()
    print(f"\n{kind.upper().replace('-', ' ')} — CHS thresholds")
    print(f"  {r['total']:,} courses with CHS")
    print(f"  CHS <=61   : {r['low']:,} courses")
    print(f"  CHS 61-79  : {r['mid']:,} courses")
    print(f"  CHS >=80   : {r['high']:,} courses")


def hms_to_sec(c):
    parts = F.split(F.col(c), ":")
    return F.when(F.col(c).isNotNull() & (F.col(c) != ""),
                  parts.getItem(0).cast("double") * 3600 +
                  parts.getItem(1).cast("double") * 60 +
                  parts.getItem(2).cast("double")).otherwise(F.lit(None).cast("double"))


def add_rating_timestamp(ratings_df: DataFrame) -> DataFrame:
    """`updatedon` is a Cassandra timeuuid (UUID v1) — decode its embedded time
    into `rating_ts` (same as ContentHealthMetricsModel). NULL if not v1."""
    parts = F.split(F.lower(F.col("updatedon").cast("string")), "-")
    hex60 = F.concat(F.substring(parts.getItem(2), 2, 3), parts.getItem(1), parts.getItem(0))
    ticks = F.conv(hex60, 16, 10).cast("long")
    return ratings_df.withColumn(
        "rating_ts",
        F.when((F.size(parts) == 5) & (F.substring(parts.getItem(2), 1, 1) == "1"),
               ((ticks - F.lit(122192928000000000)) / F.lit(10000000.0)).cast("timestamp")))


def metric_windows(ref_date):
    """Same windows the health job derives from its run date."""
    calculated_month = ref_date.replace(day=1)
    last_month_end = calculated_month - timedelta(days=1)
    last_month_start = last_month_end.replace(day=1)
    three_month_start = (last_month_start - timedelta(days=1)).replace(day=1)
    three_month_start = (three_month_start - timedelta(days=1)).replace(day=1)
    return {
        "calculated_month":  calculated_month.strftime("%Y-%m-%d"),
        "last_month_start":  last_month_start.strftime("%Y-%m-%d"),
        "last_month_end":    last_month_end.strftime("%Y-%m-%d"),
        "three_month_start": three_month_start.strftime("%Y-%m-%d"),
    }


# =============================================================================
# SCORM DETECTION (hierarchy based, same as health job)
# =============================================================================
def scorm_course_ids(spark) -> DataFrame:
    hierarchy_df = spark.read.parquet(ParquetFileConstants.CONTENT_HIERARCHY_SELECT_PARQUET_FILE) \
        .withColumnRenamed("identifier", "courseID")

    child_schema = StructType([
        StructField("mimeType", StringType(), True),
        StructField("children", ArrayType(StructType([
            StructField("mimeType", StringType(), True)
        ])), True)
    ])
    hierarchy_schema = StructType([StructField("children", ArrayType(child_schema), True)])

    exploded = hierarchy_df.withColumn("hierarchy", F.from_json(F.col("hierarchy"), hierarchy_schema)) \
                           .withColumn("level1_child", F.explode_outer(F.col("hierarchy.children")))

    level1 = exploded \
        .withColumn("m", F.when(F.col("level1_child.mimeType").endswith("html-archive"), 1).otherwise(0)) \
        .groupBy("courseID").agg(F.max("m").alias("lvl1_flag"))
    level2 = exploded \
        .withColumn("level2_child", F.explode_outer(F.col("level1_child.children"))) \
        .withColumn("m", F.when(F.col("level2_child.mimeType").endswith("html-archive"), 1).otherwise(0)) \
        .groupBy("courseID").agg(F.max("m").alias("lvl2_flag"))

    return level1.join(level2, "courseID", "outer") \
        .na.fill(0, subset=["lvl1_flag", "lvl2_flag"]) \
        .filter(F.greatest("lvl1_flag", "lvl2_flag") == 1) \
        .select(F.col("courseID").alias("content_id")).distinct()


# =============================================================================
# DRUID TIME SPENT
#   • Fetches in 7-day chunks; any chunk that hits the row limit is split in
#     half and re-fetched, so (course, user) rows are never silently truncated.
#   • Only events with 0 < edata_duration count; each event is capped at
#     MAX_EVENT_SEC (bad device clocks produce negative / years-long durations).
# =============================================================================
DRUID_ROW_LIMIT  = 5000000
DRUID_CHUNK_DAYS = 7
MAX_EVENT_SEC    = 4 * 3600   # one player session longer than 4h is treated as 4h


def fetch_druid_time_spent(spark, druid_host, start_date, end_date):
    """Avg total time (sec) per user per course over [start_date, end_date).
    Returns DataFrame(content_id, avg_actual_time_spent) or None."""
    from dfutil.utils import utils

    def query(a, b):
        return f"""
            SELECT
                object_rollup_l1 AS content_id,
                actor_id,
                SUM(CASE WHEN edata_duration > {MAX_EVENT_SEC} THEN {MAX_EVENT_SEC}
                         ELSE edata_duration END) AS user_total_time_spent
            FROM "telemetry-events-syncts"
            WHERE eid = 'END' AND edata_type = 'Player'
              AND object_rollup_l1 IS NOT NULL AND object_rollup_l1 <> ''
              AND edata_duration > 0
              AND __time >= '{a:%Y-%m-%d %H:%M:%S}' AND __time < '{b:%Y-%m-%d %H:%M:%S}'
            GROUP BY object_rollup_l1, actor_id
        """

    def fetch(a, b, depth=0):
        pad = "  " * (depth + 1)
        try:
            df = utils.druidDFOption(query(a, b), druid_host, limit=DRUID_ROW_LIMIT, spark=spark)
        except Exception as e:
            print(f"{pad}⚠️  {a:%Y-%m-%d %H:%M} → {b:%Y-%m-%d %H:%M} failed: {e}")
            return []
        if df is None:
            print(f"{pad}⚠️  {a:%Y-%m-%d %H:%M} → {b:%Y-%m-%d %H:%M}: empty")
            return []
        df = df.cache()
        n = df.count()
        if n >= DRUID_ROW_LIMIT:
            if (b - a) <= timedelta(hours=1):
                print(f"{pad}❌ {a} → {b}: still at row limit with a 1-hour window — data truncated!")
                return [df]
            df.unpersist()
            mid = a + (b - a) / 2
            print(f"{pad}✂️  {a:%Y-%m-%d %H:%M} → {b:%Y-%m-%d %H:%M}: hit {DRUID_ROW_LIMIT:,} rows, splitting")
            return fetch(a, mid, depth + 1) + fetch(mid, b, depth + 1)
        print(f"{pad}✅ {a:%Y-%m-%d %H:%M} → {b:%Y-%m-%d %H:%M}: {n:,} rows")
        return [df]

    start = datetime.strptime(start_date, "%Y-%m-%d")
    end   = datetime.strptime(end_date,   "%Y-%m-%d")
    print(f"  📅 Druid: {start_date} → {end_date} in {DRUID_CHUNK_DAYS}-day chunks "
          f"(events capped at {MAX_EVENT_SEC}s, non-positive excluded)")
    parts, cur = [], start
    while cur < end:
        nxt = min(cur + timedelta(days=DRUID_CHUNK_DAYS), end)
        parts += fetch(cur, nxt)
        cur = nxt

    if not parts:
        print("  ⚠️  No Druid data fetched — time spent will be 0 for all courses.")
        return None
    combined = parts[0]
    for p in parts[1:]:
        combined = combined.unionByName(p)
    result = combined.groupBy("content_id", "actor_id") \
        .agg(F.sum("user_total_time_spent").alias("total_time")) \
        .groupBy("content_id").agg(F.avg("total_time").alias("avg_actual_time_spent")) \
        .cache()
    print(f"  ✅ Druid time spent: {result.count():,} courses")
    return result


# =============================================================================
# CHS COMPUTATION for a given course set (same formula as health job)
# =============================================================================
def compute_chs(spark, config, courses: DataFrame, w: dict, druid_time) -> DataFrame:
    """courses: content_id, content_duration. Returns one row per course with CHS."""
    wh = config.warehouseReportDir
    ids = courses.select("content_id").distinct().cache()

    enrol_win = spark.read.parquet(f"{wh}/{config.dwEnrollmentsTable}") \
        .filter((F.col("enrolled_on") >= F.lit(w["three_month_start"])) &
                (F.col("enrolled_on") <= F.lit(w["last_month_end"]))) \
        .join(ids, "content_id", "inner").cache()
    resources = spark.read.parquet(f"{wh}/{config.dwContentResourceTable}") \
        .join(ids, "content_id", "inner").cache()
    consumption = spark.read.parquet(CONSUMPTION_PATH).filter(F.col("status") == 2)
    ratings = spark.read.parquet(ParquetFileConstants.RATING_PARQUET_FILE)

    # ── 1. Completion rate ────────────────────────────────────────────────────
    print("  📊 Completion Rate...")
    completion = enrol_win.groupBy("content_id").agg(
        F.count("*").alias("total_enrolments"),
        F.count(F.when(F.col("first_completed_on").isNotNull(), 1)).alias("total_completions"),
    ).withColumn("completion_rate_value",
                 F.round(F.col("total_completions") / F.col("total_enrolments") * 100, 2)) \
     .withColumn("completion_rate_score",
                 F.when(F.col("completion_rate_value") > 70, 5)
                  .when(F.col("completion_rate_value") >= 50, 4)
                  .when(F.col("completion_rate_value") >= 30, 3)
                  .when(F.col("completion_rate_value") >= 15, 2)
                  .otherwise(1)) \
     .withColumn("completion_rate_weighted_score",
                 F.round(F.col("completion_rate_score") / 5.0 * W_COMPLETION, 2)) \
     .select("content_id", "completion_rate_value", "completion_rate_score", "completion_rate_weighted_score")

    # ── 2. Drop-off rate ──────────────────────────────────────────────────────
    print("  📊 Drop-off Rate...")
    res_pc = resources.select("content_id", "resource_id")
    total_res = res_pc.groupBy("content_id").agg(F.count("resource_id").alias("total_resources"))
    completed = consumption.join(
        F.broadcast(res_pc),
        (consumption["contentid"] == res_pc["resource_id"]) & (consumption["courseid"] == res_pc["content_id"]),
        "inner",
    ).select(F.col("userid").alias("user_id"),
             F.col("courseid").alias("content_id"),
             F.col("contentid").alias("resource_id"))
    per_user = completed.groupBy("user_id", "content_id") \
        .agg(F.countDistinct("resource_id").alias("completed_resource_count"))

    dropoff = enrol_win.select("user_id", "content_id") \
        .join(per_user, ["user_id", "content_id"], "left") \
        .fillna(0, subset=["completed_resource_count"]) \
        .join(F.broadcast(total_res), "content_id", "inner") \
        .withColumn("is_dropoff",
                    F.when((F.col("completed_resource_count") == 1) & (F.col("total_resources") > 1), 1)
                     .otherwise(0)) \
        .groupBy("content_id").agg(F.count("*").alias("total_starters"),
                                   F.sum("is_dropoff").alias("dropoff_count")) \
        .withColumn("dropoff_rate_value",
                    F.round(F.col("dropoff_count") / F.col("total_starters") * 100, 2)) \
        .withColumn("dropoff_rate_score",
                    F.when(F.col("dropoff_rate_value") < 2, 5)
                     .when(F.col("dropoff_rate_value") < 5, 4)
                     .when(F.col("dropoff_rate_value") < 10, 3)
                     .when(F.col("dropoff_rate_value") < 20, 2)
                     .otherwise(1)) \
        .withColumn("dropoff_rate_weighted_score",
                    F.round(F.col("dropoff_rate_score") / 5.0 * W_DROPOFF, 2)) \
        .select("content_id", "dropoff_rate_value", "dropoff_rate_score", "dropoff_rate_weighted_score")

    # ── 3. Average rating ─────────────────────────────────────────────────────
    print("  📊 Average Rating...")
    rids = ids.withColumnRenamed("content_id", "activityid")
    # Same as the health job: 3-month window on the date decoded from the
    # `updatedon` timeuuid (a plain date compare on updatedon matches nothing).
    cur = add_rating_timestamp(ratings) \
        .filter((F.to_date(F.col("rating_ts")) >= F.lit(w["three_month_start"])) &
                (F.to_date(F.col("rating_ts")) <= F.lit(w["last_month_end"]))) \
        .join(rids, "activityid", "inner")

    rating_stats = cur.groupBy("activityid").agg(
        F.avg("rating").alias("avg_rating_value"),
        F.count("*").alias("total_ratings"),
        F.count(F.when(F.col("rating") <= 2, 1)).alias("low_rating_count"),
    ).withColumn("red_flag",  # >5% of ratings are 1-2 star AND at least 20 such ratings
                 (F.col("low_rating_count") > F.col("total_ratings") * 0.05) &
                 (F.col("low_rating_count") >= 20))

    ps = rating_stats.agg(F.mean("avg_rating_value").alias("m"),
                          F.stddev("avg_rating_value").alias("sd")).first()
    mean, sd = (ps["m"] or 0.0), (ps["sd"] or 0.0)
    print(f"  Rating mean: {mean:.4f}, SD: {sd:.4f}")

    avg_rating = rating_stats.withColumn(
        "avg_rating_score",
        F.when(F.col("avg_rating_value") >= mean + sd, 5)
         .when(F.col("avg_rating_value") >= mean + 0.3 * sd, 4)
         .when(F.col("avg_rating_value") >= mean - 0.3 * sd, 3)
         .when(F.col("avg_rating_value") >= mean - sd, 2)
         .otherwise(1)
    ).withColumn("avg_rating_weighted_score",
                 F.round(F.col("avg_rating_score") / 5.0 * W_AVG_RATING, 2)) \
     .select(F.col("activityid").alias("content_id"),
             F.round("avg_rating_value", 2).alias("avg_rating_value"),
             "avg_rating_score", "avg_rating_weighted_score", "red_flag")

    # ── 4. Resource length distribution ───────────────────────────────────────
    print("  📊 Resource Length Distribution...")
    resource_len = resources.withColumn("duration_sec", hms_to_sec("resource_duration")) \
        .groupBy("content_id").agg(
            F.count("resource_id").alias("total_resources"),
            F.count(F.when(F.col("duration_sec") < 600, 1)).alias("optimal_count"),
            F.count(F.when(F.col("duration_sec") > 1800, 1)).alias("outlier_count"),
        ).withColumn("pct_optimal",
                     F.round(F.col("optimal_count") / F.col("total_resources") * 100, 2)) \
        .withColumn("resource_length_score",
                    F.when((F.col("pct_optimal") >= 70) & (F.col("outlier_count") == 0), 5)
                     .when((F.col("pct_optimal") >= 60) & (F.col("outlier_count") <= 1), 4)
                     .when((F.col("pct_optimal") >= 40) | (F.col("outlier_count") <= 2), 3)
                     .when((F.col("pct_optimal") >= 20) | (F.col("outlier_count") >= 3), 2)
                     .otherwise(1)) \
        .withColumn("resource_length_weighted_score",
                    F.round(F.col("resource_length_score") / 5.0 * W_RESOURCE, 2)) \
        .select("content_id", "pct_optimal", "outlier_count",
                "resource_length_score", "resource_length_weighted_score")

    # ── 5. Feedback sentiment ─────────────────────────────────────────────────
    print("  📊 Feedback Sentiment...")
    try:
        sentiment = spark.read.parquet(SENTIMENT_PATH) \
            .join(ids, "content_id", "inner") \
            .select("content_id", F.col("score").cast("int").alias("feedback_sentiment_score")) \
            .withColumn("feedback_sentiment_weighted_score",
                        F.round(F.col("feedback_sentiment_score") / 5.0 * W_SENTIMENT, 2))
    except Exception as e:
        print(f"  ⚠️  Sentiment parquet not found, metric zeroed: {e}")
        sentiment = spark.createDataFrame([], StructType([
            StructField("content_id", StringType(), True),
            StructField("feedback_sentiment_score", IntegerType(), True),
            StructField("feedback_sentiment_weighted_score", DoubleType(), True),
        ]))

    # ── 6. Time spent vs expected ─────────────────────────────────────────────
    print("  📊 Time Spent vs Expected...")
    expected = courses.select("content_id", hms_to_sec("content_duration").alias("expected_duration_sec"))
    if druid_time is not None:
        tv = F.col("time_spent_value")
        time_spent = druid_time.join(expected, "content_id", "inner") \
            .withColumn("time_spent_value",
                        F.when(F.col("expected_duration_sec").isNotNull() & (F.col("expected_duration_sec") > 0),
                               F.round(F.col("avg_actual_time_spent") / F.col("expected_duration_sec") * 100, 2))
                         .otherwise(F.lit(None).cast("double"))) \
            .withColumn("time_spent_score",
                        F.when(tv.between(80, 120), 5)
                         .when(tv.between(60, 79) | tv.between(121, 140), 4)
                         .when(tv.between(40, 59) | tv.between(141, 160), 3)
                         .when(tv.between(20, 39) | tv.between(161, 200), 2)
                         .otherwise(1)) \
            .withColumn("time_spent_weighted_score",
                        F.round(F.col("time_spent_score") / 5.0 * W_TIME_SPENT, 2)) \
            .select("content_id",
                    F.col("avg_actual_time_spent").alias("time_spent_actual_sec"),
                    F.col("expected_duration_sec").alias("time_spent_expected_sec"),
                    "time_spent_value", "time_spent_score", "time_spent_weighted_score")
    else:
        time_spent = spark.createDataFrame([], StructType([
            StructField("content_id", StringType(), True),
            StructField("time_spent_actual_sec", DoubleType(), True),
            StructField("time_spent_expected_sec", DoubleType(), True),
            StructField("time_spent_value", DoubleType(), True),
            StructField("time_spent_score", IntegerType(), True),
            StructField("time_spent_weighted_score", DoubleType(), True),
        ]))

    # ── Combine ───────────────────────────────────────────────────────────────
    print("  🔗 Joining all metrics...")
    all_metrics = ids \
        .join(completion, "content_id", "left") \
        .join(dropoff, "content_id", "left") \
        .join(avg_rating, "content_id", "left") \
        .join(resource_len, "content_id", "left") \
        .join(sentiment, "content_id", "left") \
        .join(time_spent, "content_id", "left") \
        .fillna(0, subset=[
            "completion_rate_weighted_score", "completion_rate_score", "completion_rate_value",
            "dropoff_rate_weighted_score", "dropoff_rate_score", "dropoff_rate_value",
            "avg_rating_weighted_score", "avg_rating_score", "avg_rating_value",
            "resource_length_weighted_score", "resource_length_score", "pct_optimal", "outlier_count",
            "feedback_sentiment_weighted_score", "feedback_sentiment_score",
            "time_spent_weighted_score", "time_spent_score", "time_spent_value",
            "time_spent_actual_sec", "time_spent_expected_sec",
        ]) \
        .withColumn("dynamic_raw",
                    F.col("completion_rate_weighted_score") + F.col("dropoff_rate_weighted_score") +
                    F.col("avg_rating_weighted_score") + F.col("feedback_sentiment_weighted_score") +
                    F.col("time_spent_weighted_score")) \
        .withColumn("static_raw", F.col("resource_length_weighted_score")) \
        .withColumn("total_health_score",
                    F.round((F.col("dynamic_raw") / D_DYNAMIC_MAX) * 50 +
                            (F.col("static_raw") / D_STATIC_MAX) * 50, 2))

    # Same columns as the non-SCORM parquet
    calculated_at = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")
    return all_metrics.select(
        "content_id",
        F.col("completion_rate_value").cast("double"),
        F.col("completion_rate_weighted_score").cast("double"),
        F.col("dropoff_rate_value").cast("double"),
        F.col("dropoff_rate_weighted_score").cast("double"),
        F.col("avg_rating_value").cast("double"),
        F.col("avg_rating_weighted_score").cast("double"),
        F.col("pct_optimal").cast("double").alias("resource_length_value"),
        F.col("resource_length_weighted_score").cast("double"),
        F.col("feedback_sentiment_weighted_score").cast("double").alias("sentiment_weighted_score"),
        F.col("time_spent_value").cast("double"),
        F.col("time_spent_weighted_score").cast("double"),
        F.col("total_health_score").cast("double"),
        F.coalesce(F.col("red_flag"), F.lit(False)).cast("boolean").alias("health_score_red_flag"),
        F.lit(calculated_at).alias("calculated_at"),
    )


# =============================================================================
# REPORT
# =============================================================================
def run(spark, config, ref_override=None):
    global RUN_DIR

    ref_date = datetime.strptime(ref_override, "%Y-%m-%d").date() if ref_override \
        else datetime.now().date()
    cutoff = ref_date - timedelta(days=ELIGIBLE_DAYS)
    w = metric_windows(ref_date)
    month_name = datetime.strptime(w["last_month_start"], "%Y-%m-%d").strftime("%B")   # e.g. September
    band_col = f"band_{month_name.lower()}"

    RUN_DIR = os.path.join(OUTPUT_ROOT, ref_date.strftime("%Y-%m"))
    os.makedirs(RUN_DIR, exist_ok=True)

    banner(f"CONTENT HEALTH SCORE — {month_name} (as of {ref_date})")
    print(f"  Reference date        : {ref_date}")
    print(f"  Eligibility cutoff    : last_published_on ≤ {cutoff}  (≥ {ELIGIBLE_DAYS} days)")
    print(f"  Metric windows        : enrolments {w['three_month_start']} → {w['last_month_end']}, "
          f"ratings {w['three_month_start']} → {w['last_month_end']}")
    print(f"  Output                : {RUN_DIR}")

    # ── Course universe ───────────────────────────────────────────────────────
    content = spark.read.parquet(CONTENT_PATH) \
        .filter(F.col("content_type").isin(["Course", "Moderated Course"]))
    names = content.select("content_id", "content_name").dropDuplicates(["content_id"])

    live = content.filter(F.col("content_status").isin("Live", "LIVE"))
    live_ids = live.select("content_id").distinct().cache()
    live_3m = live.filter(F.to_date(F.col("last_published_on")) <= F.lit(cutoff.isoformat()).cast("date"))
    live_3m_ids = live_3m.select("content_id").distinct().cache()

    print("\n  🔍 Detecting SCORM courses...")
    scorm = scorm_course_ids(spark).cache()

    eligible = {
        "Non-SCORM": live_3m_ids.join(scorm, "content_id", "left_anti").cache(),
        "SCORM":     live_3m_ids.join(scorm, "content_id", "left_semi").cache(),
    }

    # ── Druid time spent: fetched ONCE, shared by both populations ───────────
    sub("Fetching Druid time spent (shared)")
    druid_time = fetch_druid_time_spent(spark, config.sparkDruidRouterHost,
                                        w["three_month_start"], w["calculated_month"])
    if druid_time is not None:
        druid_time = druid_time.cache()

    # ── CHS computation for both populations ─────────────────────────────────
    chs = {}
    for kind in ("Non-SCORM", "SCORM"):
        sub(f"Computing {kind} CHS")
        courses = live_3m.select("content_id", "content_duration") \
            .join(eligible[kind], "content_id", "left_semi") \
            .dropDuplicates(["content_id"]).cache()
        print(f"  {kind} courses to score: {courses.count():,}")
        chs[kind] = compute_chs(spark, config, courses, w, druid_time).cache()

    # ── The 2 CSVs ────────────────────────────────────────────────────────────
    sub("Writing CHS CSVs")
    for kind, df in chs.items():
        out = add_band(df, band_col=band_col).join(names, "content_id", "left")
        cols = ["content_id", "content_name", "total_health_score", band_col] + \
               [c for c in df.columns if c not in ("content_id", "total_health_score")]
        write_csv(out.select(*cols).orderBy(F.desc("total_health_score")),
                  f"chs_{kind.lower().replace('-', '_')}_scores")

    # ── Live-course breakdown ─────────────────────────────────────────────────
    total_live = live_ids.count()
    scorm_live = live_ids.join(scorm, "content_id", "left_semi").count()
    non_scorm_live = total_live - scorm_live
    live_before_3m = live_3m_ids.count()

    stats, gap_lists = {}, {}
    for kind in ("Non-SCORM", "SCORM"):
        chs_ids = chs[kind].select("content_id").distinct()
        missing = eligible[kind].join(chs_ids, "content_id", "left_anti").join(names, "content_id", "left").cache()
        extra = chs_ids.join(eligible[kind], "content_id", "left_anti").join(names, "content_id", "left").cache()
        stats[kind] = {"eligible": eligible[kind].count(), "chs": chs_ids.count(),
                       "missing": missing.count(), "extra": extra.count()}
        gap_lists[kind] = (missing, extra)

    print("\n" + "=" * 90)
    print(f"LIVE-COURSE BREAKDOWN ({month_name}, as of {ref_date})")
    print("=" * 90)
    for k, v in [
        ("Total Live Courses",                    total_live),
        ("SCORM Courses (live)",                  scorm_live),
        ("Non-SCORM Courses (live)",              non_scorm_live),
        ("Non-SCORM Courses eligible for CHS",    stats["Non-SCORM"]["eligible"]),
        ("SCORM Courses analysed (90+ days)",     stats["SCORM"]["chs"]),
        ("Non-SCORM Courses analysed (90+ days)", stats["Non-SCORM"]["chs"]),
    ]:
        print(f"  {k:<55}: {v}")
    print("=" * 90)

    # ── Eligibility metrics (Non-SCORM | SCORM) + gap lists ───────────────────
    rows = [
        ("Total Live Courses",                                       total_live,     total_live),
        ("Live Courses published before 3 months (≥ 90 days)",       live_before_3m, live_before_3m),
        ("Live courses of this type published before 3 months (CHS eligible)",
         stats["Non-SCORM"]["eligible"], stats["SCORM"]["eligible"]),
        ("Courses with CHS computed",                                stats["Non-SCORM"]["chs"],     stats["SCORM"]["chs"]),
        ("Eligible courses without CHS",                             stats["Non-SCORM"]["missing"], stats["SCORM"]["missing"]),
        ("Extra courses with CHS (not currently eligible)",          stats["Non-SCORM"]["extra"],   stats["SCORM"]["extra"]),
    ]
    print("\n" + "=" * 90)
    print(f"CHS ELIGIBILITY METRICS ({month_name}, as of {ref_date})")
    print("=" * 90)
    print(f"  {'Metric':<66} {'Non-SCORM':>10} {'SCORM':>10}")
    print(f"  {'-' * 66} {'-' * 10} {'-' * 10}")
    for m, a, b in rows:
        print(f"  {m:<66} {a:>10,} {b:>10,}")

    for kind in ("Non-SCORM", "SCORM"):
        missing, extra = gap_lists[kind]
        for title, df, n in ((f"{kind}: eligible courses without CHS", missing, stats[kind]["missing"]),
                             (f"{kind}: extra courses with CHS (not currently eligible)", extra, stats[kind]["extra"])):
            sub(f"{title} ({n})")
            if n:
                df.select("content_id", "content_name").orderBy("content_id").show(n, truncate=False)
            else:
                print("  none")

    # ── Band breakdown per type ───────────────────────────────────────────────
    for kind in ("SCORM", "Non-SCORM"):
        print(f"\n{kind.upper().replace('-', ' ')}")
        add_band(chs[kind], band_col=band_col) \
            .groupBy(band_col).agg(F.count("*").alias("course_count")) \
            .orderBy(band_col).show(truncate=False)
        print_chs_thresholds(chs[kind], kind)


def main():
    p = argparse.ArgumentParser(description="Monthly CHS report (SCORM + non-SCORM computed, no Redis/Postgres)")
    p.add_argument("--ref-date", default=None,
                   help="YYYY-MM-DD; default = today")
    args = p.parse_args()

    os.environ["PYSPARK_SUBMIT_ARGS"] = "--packages org.postgresql:postgresql:42.6.0 pyspark-shell"
    spark = SparkSession.builder \
        .appName("CHS Monthly Report") \
        .config("spark.sql.shuffle.partitions", "400") \
        .config("spark.executor.memory", "180g") \
        .config("spark.driver.memory", "60g") \
        .config("spark.memory.fraction", "0.8") \
        .config("spark.memory.storageFraction", "0.3") \
        .config("spark.memory.offHeap.enabled", "true") \
        .config("spark.memory.offHeap.size", "10g") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.adaptive.skewJoin.enabled", "true") \
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    t0 = datetime.now()
    print(f"[START] CHS report at {t0:%Y-%m-%d %H:%M:%S}")
    config = create_config(get_environment_config())
    run(spark, config, args.ref_date)
    print(f"\n[END] Duration: {datetime.now() - t0}")
    spark.stop()


if __name__ == "__main__":
    main()
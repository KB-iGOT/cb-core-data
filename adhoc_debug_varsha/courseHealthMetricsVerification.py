import findspark
findspark.init()

import os
from datetime import datetime, timedelta
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.functions import (
    col, when, count, lit, countDistinct
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType
)

import sys
sys.path.append(str(Path(__file__).resolve().parents[2]))

from constants.ParquetFileConstants import ParquetFileConstants
from jobs.config import get_environment_config
from jobs.default_config import create_config

# ── Constants ──────────────────────────────────────────────────────────────────
W_COMPLETION  = 5
W_DROPOFF     = 15
W_AVG_RATING  = 10
W_RESOURCE    = 10
W_SENTIMENT   = 10
W_TIME_SPENT  = 10
D_DYNAMIC_MAX = 50
D_STATIC_MAX  = 10

# ── Date windows (same logic as prod job) ─────────────────────────────────────
now = datetime.utcnow()
last_month_end_dt    = datetime(now.year, now.month, 1) - timedelta(days=1)
last_month_start_dt  = datetime(last_month_end_dt.year, last_month_end_dt.month, 1)
last_month_start     = last_month_start_dt.strftime("%Y-%m-%d")
last_month_end       = last_month_end_dt.strftime("%Y-%m-%d")

three_month_start_dt = (last_month_start_dt - timedelta(days=1)).replace(day=1)
three_month_start_dt = (three_month_start_dt - timedelta(days=1)).replace(day=1)
three_month_start    = three_month_start_dt.strftime("%Y-%m-%d")

print(f"📅 Last month window : {last_month_start} to {last_month_end}")
print(f"📅 3-month window    : {three_month_start} to {last_month_end}")

# ══════════════════════════════════════════════════════════════════════════════
# ── CONFIGURE YOUR TEST IDs HERE ─────────────────────────────────────────────
# ══════════════════════════════════════════════════════════════════════════════
TEST_IDS = [
    "do_113937527988617216125",
    "do_114044864313794560191",
    "do_113975500341100544187",
    "do_11397563707523072017",
    "do_114030974428545024112"
]
# ══════════════════════════════════════════════════════════════════════════════

spark = SparkSession.builder \
    .appName("PROD Verification v2") \
    .config("spark.executor.memory", "120g") \
    .config("spark.driver.memory", "60g") \
    .config("spark.sql.shuffle.partitions", "50") \
    .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
    .getOrCreate()

config_dict = get_environment_config()
config      = create_config(config_dict)
warehouse_path = config.warehouseReportDir

test_df = spark.createDataFrame([(i,) for i in TEST_IDS], ["content_id"])

print("\n📥 Reading source data...")
enrolment_df        = spark.read.parquet(f"{warehouse_path}/{config.dwEnrollmentsTable}").cache()
consumption_df      = spark.read.parquet("/home/analytics/pyspark/data-res/pq_files/cache_pq/consumption_v2") \
                          .filter(col("status") == 2).cache()
content_resource_df = spark.read.parquet(f"{warehouse_path}/{config.dwContentResourceTable}")
ratings_df          = spark.read.parquet(ParquetFileConstants.RATING_PARQUET_FILE).cache()


# ══════════════════════════════════════════════════════════════════════════════
# METRIC 1: COMPLETION RATE  [3 months: three_month_start → last_month_end]
# Shows: total enrolments, completions, rate, score, weighted_score
# ══════════════════════════════════════════════════════════════════════════════
print("\n" + "="*70)
print(f"📊 METRIC 1: COMPLETION RATE  [{three_month_start} → {last_month_end}]")
print("="*70)

completion_rate_df = enrolment_df \
    .filter(
        (col("enrolled_on") >= lit(three_month_start)) &
        (col("enrolled_on") <= lit(last_month_end))
    ) \
    .join(test_df, "content_id", "inner") \
    .groupBy("content_id").agg(
        count("*").alias("total_enrolments"),
        count(when(col("first_completed_on").isNotNull(), 1)).alias("total_completions")
    ).withColumn(
        "completion_rate_value",
        F.round((col("total_completions") / col("total_enrolments")) * 100, 2)
    ).withColumn(
        "completion_rate_score",
        when(col("completion_rate_value") > 70,  5)
        .when(col("completion_rate_value") >= 50, 4)
        .when(col("completion_rate_value") >= 30, 3)
        .when(col("completion_rate_value") >= 15, 2)
        .otherwise(1)
    ).withColumn(
        "completion_rate_weighted_score",
        F.round((col("completion_rate_score") / 5.0) * W_COMPLETION, 2)
    ).select(
        "content_id", "total_enrolments", "total_completions",
        "completion_rate_value", "completion_rate_score", "completion_rate_weighted_score"
    )

completion_rate_df.show(truncate=False)


# ══════════════════════════════════════════════════════════════════════════════
# METRIC 2: DROP-OFF RATE  [3 months: three_month_start → last_month_end]
# Shows: total starters, dropoff count, total resources per course, rate, score
# ══════════════════════════════════════════════════════════════════════════════
print("\n" + "="*70)
print(f"📊 METRIC 2: DROP-OFF RATE  [{three_month_start} → {last_month_end}]")
print("="*70)

resources_per_course = content_resource_df \
    .join(test_df, "content_id", "inner") \
    .select("content_id", "resource_id")

total_resources_per_course = resources_per_course \
    .groupBy("content_id") \
    .agg(count("resource_id").alias("total_resources"))

aged_enrolments = enrolment_df \
    .filter(
        (col("enrolled_on") >= lit(three_month_start)) &
        (col("enrolled_on") <= lit(last_month_end))
    ) \
    .join(test_df, "content_id", "inner") \
    .select("user_id", "content_id")

completed_resources = consumption_df \
    .join(
        F.broadcast(resources_per_course),
        (consumption_df["contentid"] == resources_per_course["resource_id"]) &
        (consumption_df["courseid"]  == resources_per_course["content_id"]),
        "inner"
    ).select(
        col("userid").alias("user_id"),
        col("courseid").alias("content_id"),
        col("contentid").alias("resource_id")
    )

completed_count_per_user = completed_resources \
    .groupBy("user_id", "content_id") \
    .agg(countDistinct("resource_id").alias("completed_resource_count"))

dropoff_rate_df = aged_enrolments \
    .join(completed_count_per_user, ["user_id", "content_id"], "left") \
    .fillna(0, subset=["completed_resource_count"]) \
    .join(F.broadcast(total_resources_per_course), "content_id", "inner") \
    .withColumn(
        "is_dropoff",
        when(
            (col("completed_resource_count") == 1) & (col("total_resources") > 1), 1
        ).otherwise(0)
    ).groupBy("content_id").agg(
        count("*").alias("total_starters"),
        F.sum("is_dropoff").alias("dropoff_count"),
        F.first("total_resources").alias("total_resources"),
        F.avg("completed_resource_count").alias("avg_resources_completed")
    ).withColumn(
        "dropoff_rate_value",
        F.round((col("dropoff_count") / col("total_starters")) * 100, 2)
    ).withColumn(
        "dropoff_rate_score",
        when(col("dropoff_rate_value") < 2,  5)
        .when(col("dropoff_rate_value") < 5,  4)
        .when(col("dropoff_rate_value") < 10, 3)
        .when(col("dropoff_rate_value") < 20, 2)
        .otherwise(1)
    ).withColumn(
        "dropoff_rate_weighted_score",
        F.round((col("dropoff_rate_score") / 5.0) * W_DROPOFF, 2)
    ).select(
        "content_id", "total_starters", "dropoff_count", "total_resources",
        F.round("avg_resources_completed", 2).alias("avg_resources_completed"),
        "dropoff_rate_value", "dropoff_rate_score", "dropoff_rate_weighted_score"
    )

dropoff_rate_df.show(truncate=False)


# ══════════════════════════════════════════════════════════════════════════════
# METRIC 3: AVERAGE RATING  [last month: last_month_start → last_month_end]
# Shows: total ratings, low ratings, low%, avg rating, platform mean/SD, score
# ══════════════════════════════════════════════════════════════════════════════
print("\n" + "="*70)
print(f"📊 METRIC 3: AVERAGE RATING  [{last_month_start} → {last_month_end}]")
print("="*70)

filtered_ratings = ratings_df \
    .filter(
        (col("updatedon") >= lit(last_month_start)) &
        (col("updatedon") <= lit(last_month_end))
    ) \
    .join(test_df.withColumnRenamed("content_id", "activityid"), "activityid", "inner")

rating_count = filtered_ratings.limit(1).count()
if rating_count == 0:
    print(f"⚠️  No ratings in last month — falling back to last 90 days from {three_month_start}")
    filtered_ratings = ratings_df \
        .filter(
            (col("updatedon") >= lit(three_month_start)) &
            (col("updatedon") <= lit(last_month_end))
        ) \
        .join(test_df.withColumnRenamed("content_id", "activityid"), "activityid", "inner")

course_rating_stats = filtered_ratings.groupBy("activityid").agg(
    F.avg("rating").alias("avg_rating_value"),
    count("*").alias("total_ratings"),
    count(when(col("rating") <= 2, 1)).alias("low_rating_count"),
    count(when(col("rating") == 5, 1)).alias("five_star_count"),
    count(when(col("rating") == 4, 1)).alias("four_star_count"),
    count(when(col("rating") == 3, 1)).alias("three_star_count"),
    count(when(col("rating") == 2, 1)).alias("two_star_count"),
    count(when(col("rating") == 1, 1)).alias("one_star_count"),
).withColumn(
    "low_rating_pct",
    F.round((col("low_rating_count") / col("total_ratings")) * 100, 2)
).withColumn(
    # PROD red flag: (5% of total > 20) AND low_rating_count >= 20
    "red_flag",
    ((col("total_ratings") * 0.05) > 20) &
    (col("low_rating_count") >= 20)
)

platform_stats = course_rating_stats.agg(
    F.mean("avg_rating_value").alias("platform_mean"),
    F.stddev("avg_rating_value").alias("platform_sd")
).collect()[0]

platform_mean = platform_stats["platform_mean"] or 0.0
platform_sd   = platform_stats["platform_sd"]   or 0.0
print(f"Platform Mean: {platform_mean:.4f}, SD: {platform_sd:.4f}")
print(f"Score bands → 5: >={platform_mean + platform_sd:.2f} | 4: >={platform_mean + 0.3*platform_sd:.2f} | "
      f"3: >={platform_mean - 0.3*platform_sd:.2f} | 2: >={platform_mean - platform_sd:.2f} | 1: below")

avg_rating_df = course_rating_stats \
    .withColumn(
        "avg_rating_score",
        when(col("avg_rating_value") >= platform_mean + platform_sd,        5)
        .when(col("avg_rating_value") >= platform_mean + 0.3 * platform_sd, 4)
        .when(col("avg_rating_value") >= platform_mean - 0.3 * platform_sd, 3)
        .when(col("avg_rating_value") >= platform_mean - platform_sd,       2)
        .otherwise(1)
    ).withColumn(
        "avg_rating_weighted_score",
        F.round((col("avg_rating_score") / 5.0) * W_AVG_RATING, 2)
    ).select(
        col("activityid").alias("content_id"),
        "total_ratings", "five_star_count", "four_star_count",
        "three_star_count", "two_star_count", "one_star_count",
        "low_rating_count", "low_rating_pct",
        F.round(col("avg_rating_value"), 2).alias("avg_rating_value"),
        "avg_rating_score", "avg_rating_weighted_score", "red_flag"
    )

avg_rating_df.show(truncate=False)


# ══════════════════════════════════════════════════════════════════════════════
# METRIC 4: RESOURCE LENGTH DISTRIBUTION
# Shows: total resources, optimal (<10min), outliers (>30min), all durations, score
# ══════════════════════════════════════════════════════════════════════════════
print("\n" + "="*70)
print("📊 METRIC 4: RESOURCE LENGTH DISTRIBUTION")
print("="*70)

resource_stats = content_resource_df \
    .join(test_df, "content_id", "inner") \
    .withColumn("duration_parts", F.split(col("resource_duration"), ":")) \
    .withColumn(
        "duration_sec",
        when(
            col("resource_duration").isNotNull() & (col("resource_duration") != ""),
            col("duration_parts").getItem(0).cast("double") * 3600 +
            col("duration_parts").getItem(1).cast("double") * 60  +
            col("duration_parts").getItem(2).cast("double")
        ).otherwise(lit(None).cast("double"))
    ) \
    .groupBy("content_id").agg(
        count("resource_id").alias("total_resources"),
        count(when(col("duration_sec") < 600,  1)).alias("optimal_count"),   # < 10 mins
        count(when(col("duration_sec") > 1800, 1)).alias("outlier_count"),   # > 30 mins
        count(when(col("duration_sec").between(600, 1800), 1)).alias("mid_range_count"),  # 10-30 mins
        F.min("duration_sec").alias("min_duration_sec"),
        F.max("duration_sec").alias("max_duration_sec"),
        F.round(F.avg("duration_sec"), 0).alias("avg_duration_sec"),
        F.collect_list("resource_duration").alias("all_durations")
    ).withColumn(
        "pct_optimal",
        F.round((col("optimal_count") / col("total_resources")) * 100, 2)
    ).withColumn(
        "resource_length_score",
        when((col("pct_optimal") >= 70) & (col("outlier_count") == 0), 5)
        .when((col("pct_optimal") >= 60) & (col("outlier_count") <= 1), 4)
        .when((col("pct_optimal") >= 40) | (col("outlier_count") <= 2), 3)
        .when((col("pct_optimal") >= 20) | (col("outlier_count") >= 3), 2)
        .otherwise(1)
    ).withColumn(
        "resource_length_weighted_score",
        F.round((col("resource_length_score") / 5.0) * W_RESOURCE, 2)
    ).select(
        "content_id", "total_resources",
        "optimal_count", "mid_range_count", "outlier_count",
        "min_duration_sec", "max_duration_sec", "avg_duration_sec",
        "all_durations", "pct_optimal",
        "resource_length_score", "resource_length_weighted_score"
    )

resource_stats.show(truncate=False)


# ══════════════════════════════════════════════════════════════════════════════
# METRIC 5: FEEDBACK SENTIMENT
# Shows: score (already computed), weighted_score
# ══════════════════════════════════════════════════════════════════════════════
print("\n" + "="*70)
print("📊 METRIC 5: FEEDBACK SENTIMENT")
print("="*70)

try:
    sentiment_df = spark.read \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .csv("/home/analytics/pyspark/data_res/pq_files/cache_pq/feedback_sentiment")

    sentiment_stats_df = sentiment_df \
        .join(test_df, "content_id", "inner") \
        .select(
            "content_id",
            col("score").cast("int").alias("feedback_sentiment_score")
        ).withColumn(
            "feedback_sentiment_weighted_score",
            F.round((col("feedback_sentiment_score") / 5.0) * W_SENTIMENT, 2)
        )

    print(f"Sentiment records for test IDs: {sentiment_stats_df.count()}")
    sentiment_stats_df.show(truncate=False)
    sentiment_available = True

except Exception as e:
    print(f"⚠️  Sentiment CSV not found or empty, zeroing metric: {e}")
    sentiment_stats_df = spark.createDataFrame([], StructType([
        StructField("content_id",                        StringType(), True),
        StructField("feedback_sentiment_score",          IntegerType(), True),
        StructField("feedback_sentiment_weighted_score", DoubleType(),  True),
    ]))
    sentiment_available = False


# ══════════════════════════════════════════════════════════════════════════════

# ══════════════════════════════════════════════════════════════════════════════
# METRIC 6: TIME SPENT VS EXPECTED  [3 months, monthly Druid queries]
# Shows: avg_actual_time_spent, expected_duration_sec, time_spent_value, score
# ══════════════════════════════════════════════════════════════════════════════
print("\n" + "="*70)
print(f"📊 METRIC 6: COURSE TIME SPENT VS EXPECTED  [{three_month_start} → {last_month_end}]")
print("="*70)

try:
    from dfutil.utils import utils as druid_utils
    from datetime import datetime as _dt

    # Build monthly windows
    windows = []
    cursor = _dt.strptime(three_month_start, "%Y-%m-%d")
    end_dt = _dt.strptime(last_month_end, "%Y-%m-%d") + timedelta(days=1)
    end_dt = end_dt.replace(day=1)
    while cursor < end_dt:
        next_cursor = cursor.replace(month=cursor.month + 1) if cursor.month < 12 else cursor.replace(year=cursor.year+1, month=1)
        next_cursor = min(next_cursor, end_dt)
        windows.append((cursor.strftime("%Y-%m-%d"), next_cursor.strftime("%Y-%m-%d")))
        cursor = next_cursor

    monthly_dfs = []
    for w_start, w_end in windows:
        query = f"""
            SELECT
                object_rollup_l1               AS content_id,
                actor_id,
                SUM(edata_duration)            AS user_total_time_spent
            FROM \"telemetry-events-syncts\"
            WHERE
                eid = 'END'
                AND edata_type = 'Player'
                AND object_rollup_l1 IS NOT NULL
                AND object_rollup_l1 <> ''
                AND __time >= '{w_start}' AND __time < '{w_end}'
            GROUP BY object_rollup_l1, actor_id
        """
        print(f"  Fetching Druid {w_start} → {w_end}...")
        df = druid_utils.druidDFOption(query, config.sparkDruidRouterHost, limit=5000000, spark=spark)
        if df is not None:
            monthly_dfs.append(df)
            print(f"  ✅ {df.count()} records")

    if monthly_dfs:
        combined = monthly_dfs[0]
        for mdf in monthly_dfs[1:]:
            combined = combined.unionByName(mdf)

        druid_result = combined \
            .join(test_df.withColumnRenamed("content_id", "content_id"), "content_id", "inner") \
            .groupBy("content_id", "actor_id") \
            .agg(F.sum("user_total_time_spent").alias("total_time")) \
            .groupBy("content_id") \
            .agg(F.avg("total_time").alias("avg_actual_time_spent"))

        # Get expected duration from content table
        content_df = spark.read.parquet(f"{warehouse_path}/{config.dwCourseTable}") \
            .join(test_df, "content_id", "inner") \
            .select("content_id", "content_duration") \
            .withColumn("duration_parts", F.split(col("content_duration"), ":")) \
            .withColumn("expected_duration_sec",
                when(
                    col("content_duration").isNotNull() & (col("content_duration") != ""),
                    col("duration_parts").getItem(0).cast("double") * 3600 +
                    col("duration_parts").getItem(1).cast("double") * 60  +
                    col("duration_parts").getItem(2).cast("double")
                ).otherwise(lit(None).cast("double"))
            ).select("content_id", "expected_duration_sec")

        time_spent_df = druid_result \
            .join(content_df, "content_id", "inner") \
            .withColumn("time_spent_value",
                when(
                    col("expected_duration_sec").isNotNull() & (col("expected_duration_sec") > 0),
                    F.round((col("avg_actual_time_spent") / col("expected_duration_sec")) * 100, 2)
                ).otherwise(lit(None).cast("double"))
            ).withColumn("time_spent_score",
                when(col("time_spent_value").between(80, 120), 5)
                .when(col("time_spent_value").between(60, 79)  | col("time_spent_value").between(121, 140), 4)
                .when(col("time_spent_value").between(40, 59)  | col("time_spent_value").between(141, 160), 3)
                .when(col("time_spent_value").between(20, 39)  | col("time_spent_value").between(161, 200), 2)
                .otherwise(1)
            ).withColumn("time_spent_weighted_score",
                F.round((col("time_spent_score") / 5.0) * W_TIME_SPENT, 2)
            ).select(
                "content_id",
                F.round("avg_actual_time_spent", 0).alias("avg_actual_time_spent_sec"),
                F.round("expected_duration_sec", 0).alias("expected_duration_sec"),
                "time_spent_value", "time_spent_score", "time_spent_weighted_score"
            )

        time_spent_df.show(truncate=False)
        time_spent_available = True
    else:
        print("⚠️  No Druid data — time_spent will be 0")
        time_spent_df = None
        time_spent_available = False

except Exception as e:
    print(f"⚠️  Druid unavailable: {e}")
    time_spent_df = None
    time_spent_available = False

# COMBINED HEALTH SCORE SUMMARY
# ══════════════════════════════════════════════════════════════════════════════
print("\n" + "="*70)
print("📊 COMBINED HEALTH SCORE SUMMARY")
print("="*70)

summary_df = test_df \
    .join(completion_rate_df.select(
        "content_id", "total_enrolments", "total_completions",
        "completion_rate_value", "completion_rate_score", "completion_rate_weighted_score"
    ), "content_id", "left") \
    .join(dropoff_rate_df.select(
        "content_id", "total_starters", "dropoff_count", "total_resources",
        "dropoff_rate_value", "dropoff_rate_score", "dropoff_rate_weighted_score"
    ), "content_id", "left") \
    .join(avg_rating_df.select(
        "content_id", "total_ratings", "low_rating_count", "low_rating_pct",
        "avg_rating_value", "avg_rating_score", "avg_rating_weighted_score", "red_flag"
    ), "content_id", "left") \
    .join(resource_stats.select(
        "content_id", "total_resources", "optimal_count", "outlier_count",
        "pct_optimal", "resource_length_score", "resource_length_weighted_score"
    ), "content_id", "left") \
    .join(sentiment_stats_df.select(
        "content_id", "feedback_sentiment_score", "feedback_sentiment_weighted_score"
    ), "content_id", "left") \
    .join(
        time_spent_df.select("content_id", "time_spent_value", "time_spent_score", "time_spent_weighted_score")
        if time_spent_available and time_spent_df is not None
        else spark.createDataFrame([], __import__("pyspark.sql.types", fromlist=["StructType"]).StructType()),
        "content_id", "left"
    ) \
    .fillna(0) \
    .withColumn(
        "dynamic_raw",
        col("completion_rate_weighted_score")    +
        col("dropoff_rate_weighted_score")       +
        col("avg_rating_weighted_score")         +
        col("feedback_sentiment_weighted_score") +
        col("time_spent_weighted_score")
    ).withColumn(
        "static_raw",
        col("resource_length_weighted_score")
    ).withColumn(
        "total_health_score",
        F.round(
            ((col("dynamic_raw") / D_DYNAMIC_MAX) * 50) +
            ((col("static_raw")  / D_STATIC_MAX)  * 50),
            2
        )
    )

print("\n── Raw data counts ───────────────────────────────────────────────────")
summary_df.select(
    "content_id",
    "total_enrolments", "total_completions",
    "total_starters",   "dropoff_count",     "total_resources",
    "total_ratings",    "low_rating_count",  "low_rating_pct",
    "optimal_count",    "outlier_count"
).show(truncate=False)

print("\n── Computed scores ───────────────────────────────────────────────────")
summary_df.select(
    "content_id",
    "completion_rate_value",  "completion_rate_score",  "completion_rate_weighted_score",
    "dropoff_rate_value",     "dropoff_rate_score",     "dropoff_rate_weighted_score",
    "avg_rating_value",       "avg_rating_score",       "avg_rating_weighted_score",   "red_flag",
    "pct_optimal",            "resource_length_score",  "resource_length_weighted_score",
    "feedback_sentiment_score",
    "time_spent_value", "time_spent_score",
    "dynamic_raw", "static_raw", "total_health_score"
).show(truncate=False)

print("\n✅ PROD verification complete")
spark.stop()

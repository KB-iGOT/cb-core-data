"""
Karma Points -- CONTINUOUS event builder
========================================

Run on a schedule (e.g. daily / weekly). Builds Kafka event records for
activity that qualified in the last LOOKBACK_DAYS days and leaves them in
`events_df` for you to push to Kafka.

KPIs covered (the ones that need continuous awarding):
    2.4 ENGAGEMENT_STREAK   -- a 4-consecutive-week block whose 4th week was
                               met inside the lookback window
    2.6 COURSE_TIME_SPENT   -- course completed inside the lookback window
                               AND >= 50% of content duration spent

Set LOOKBACK_DAYS to your run interval (7 for a weekly run). If it is larger
than the interval, the same event is emitted on more than one run, so the
consumer must be idempotent. The retro script's CONTINUOUS_HANDOFF_DATE
should equal the first date this script covers, so nothing is sent twice
or skipped.

NOTE: 2.6 reads the time-spent CSV, which must be refreshed before each run
or new completions will have no time-spent record.
"""

import findspark
findspark.init()

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Karma Continuous Events")
    .config("spark.driver.memory", "90g")
    .config("spark.executor.memory", "120g")
    .config("spark.sql.shuffle.partitions", "400")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)

# ---------------------------------------------------------------------
# CONFIG
# ---------------------------------------------------------------------
BASE_PATH = "/home/analytics/pyspark/warehouse"
LOOKBACK_DAYS = 7

window_start = F.date_sub(F.current_date(), LOOKBACK_DAYS)
window_end = F.current_date()

# ---------------------------------------------------------------------
# SOURCES
# ---------------------------------------------------------------------
userEnrolmentDF = spark.read.parquet(f"{BASE_PATH}/user_enrolments")
contentDF       = spark.read.parquet(f"{BASE_PATH}/content")

# Read the whole folder, not one part-file: the part-file name changes on
# every refresh, the folder path does not.
userTimeSpentDF = spark.read.csv(
    "/tmp/timeSpentDetails",
    header=True, inferSchema=True,
)


# ---------------------------------------------------------------------
# HELPERS (same as the retro script)
# ---------------------------------------------------------------------
def build_events(df, event_type, edata_fields, version=1):
    """df must have a user_id column. edata_fields = list of Columns, each
    aliased to the exact JSON key name expected inside data.edata."""
    return df.select(
        F.lit(event_type).alias("event_type"),
        F.col("user_id").alias("user_id"),
        F.to_json(
            F.struct(
                F.lit(event_type).alias("eventType"),
                F.struct(F.struct(*edata_fields).alias("edata")).alias("data"),
                F.lit(version).alias("version"),
            )
        ).alias("value"),
    )


def duration_to_minutes(col_name):
    """HH:MM:SS string -> minutes (same unit as userTimeSpentDF.total_time_spent)."""
    parts = F.split(F.col(col_name), ":")
    seconds = (
        F.coalesce(parts.getItem(0).cast("int"), F.lit(0)) * 3600
        + F.coalesce(parts.getItem(1).cast("int"), F.lit(0)) * 60
        + F.coalesce(parts.getItem(2).cast("int"), F.lit(0))
    )
    return F.round(seconds / 60.0, 2)


def build_streaks(completions_df):
    """One row per complete 4-consecutive-week block, per user.

    completions_df needs: user_id, first_certificate_generated_on.
    Output: user_id, start_date, end_date, qualified_on
      start_date   = Monday of week 1 of the block
      end_date     = Sunday of week 4 of the block
      qualified_on = first completion date in week 4 (the day the streak was
                     actually met) -- only used for retro/continuous cut-offs
    A run of N consecutive weeks yields floor(N/4) non-overlapping blocks.
    Blocks are anchored at the start of each run over the user's FULL
    history, so they match what the retro script produced.
    """
    weekly = (
        completions_df
        .withColumn("completion_date", F.to_date("first_certificate_generated_on"))
        .filter(F.col("completion_date").isNotNull())
        .withColumn("week_start", F.to_date(F.date_trunc("week", F.col("completion_date"))))
        # continuous week index (1970-01-05 is a Monday) -- safe across years
        .withColumn(
            "abs_week",
            F.floor(F.datediff(F.col("week_start"), F.lit("1970-01-05").cast("date")) / 7).cast("long"),
        )
        .groupBy("user_id", "abs_week")
        .agg(F.min("completion_date").alias("first_completion_date"))
    )

    w_seq = Window.partitionBy("user_id").orderBy("abs_week")
    runs = (
        weekly
        .withColumn("grp", F.col("abs_week") - F.row_number().over(w_seq))
        .groupBy("user_id", "grp")
        .agg(F.min("abs_week").alias("run_start_abs"), F.count("*").alias("run_len"))
        .filter(F.col("run_len") >= 4)  # also keeps sequence() below ascending
    )

    blocks = (
        runs
        .withColumn(
            "k",
            F.explode(F.sequence(F.lit(0), F.floor(F.col("run_len") / 4).cast("int") - 1)),
        )
        .withColumn("block_start_abs", F.col("run_start_abs") + F.col("k") * 4)
        .withColumn("block_end_abs", F.col("block_start_abs") + 3)
    )

    return (
        blocks
        .join(
            weekly.select(
                "user_id",
                F.col("abs_week").alias("block_end_abs"),
                F.col("first_completion_date").alias("qualified_on"),
            ),
            on=["user_id", "block_end_abs"],
        )
        # week index -> dates (1970-01-05 is a Monday)
        .withColumn("start_date", F.expr("date_add(to_date('1970-01-05'), cast(7 * block_start_abs as int))"))
        .withColumn("end_date", F.expr("date_add(to_date('1970-01-05'), cast(7 * block_end_abs + 6 as int))"))
        .select("user_id", "start_date", "end_date", "qualified_on")
    )


contentDF = contentDF.withColumn("content_duration_minutes", duration_to_minutes("content_duration"))

# completed enrolments (certificate_id present & length > 5) -- FULL history
enrolments_completed = (
    userEnrolmentDF
    .filter(F.col("certificate_id").isNotNull() & (F.length(F.col("certificate_id")) > 5))
    .join(contentDF.select("content_id", "content_duration_minutes"), on="content_id", how="left")
)

# ---------------------------------------------------------------------
# 2.4  ENGAGEMENT_STREAK  -- streaks met (4th week) inside the window
# ---------------------------------------------------------------------
new_streaks = build_streaks(enrolments_completed).filter(
    (F.col("qualified_on") >= window_start) & (F.col("qualified_on") <= window_end)
)

e_2_4 = build_events(
    new_streaks,
    "ENGAGEMENT_STREAK",
    [
        F.col("user_id").alias("userId"),
        F.date_format("start_date", "dd-MM-yyyy").alias("startDate"),
        F.date_format("end_date", "dd-MM-yyyy").alias("endDate"),
    ],
)

# ---------------------------------------------------------------------
# 2.6  COURSE_TIME_SPENT  -- completed inside the window AND >= 50% time
# ---------------------------------------------------------------------
recent_time_spent_ok = (
    enrolments_completed
    .filter(
        (F.to_date("first_certificate_generated_on") >= window_start)
        & (F.to_date("first_certificate_generated_on") <= window_end)
    )
    .select("user_id", "content_id", "batch_id", "content_duration_minutes")
    .join(userTimeSpentDF.select("user_id", "content_id", "total_time_spent"),
          on=["user_id", "content_id"], how="inner")
    .filter(F.col("content_duration_minutes") > 0)
    .filter(F.col("total_time_spent") >= 0.5 * F.col("content_duration_minutes"))
    .dropDuplicates(["user_id", "content_id"])
)

e_2_6 = build_events(
    recent_time_spent_ok,
    "COURSE_TIME_SPENT",
    [
        F.col("user_id").alias("userId"),
        F.col("content_id").alias("courseId"),
        F.col("batch_id").alias("batchId"),
    ],
)

# ---------------------------------------------------------------------
# ALL EVENTS -> events_df (push this to Kafka)
# ---------------------------------------------------------------------
events_df = e_2_4.unionByName(e_2_6)

events_df.groupBy("event_type").count().orderBy("event_type").show(truncate=False)
for et in ["ENGAGEMENT_STREAK", "COURSE_TIME_SPENT"]:
    events_df.filter(F.col("event_type") == et).select("value").show(2, truncate=False)

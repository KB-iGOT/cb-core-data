"""
Karma Points -- RETROSPECTIVE event builder
===========================================

Builds Kafka event records (NOT points) for retrospective awarding and
leaves them in `events_df` for you to push to Kafka.

events_df columns:
    event_type : eventType string (handy for filtering / counts)
    user_id    : user the event is for (handy as a Kafka key)
    value      : the full event JSON, exactly in the agreed structure

KPIs covered here (retrospection applies to all of these):
    1.3 FIRST_LOGIN                    (first login on the mobile app)
    1.4 VERIFIED_PROFILE               (profile_status = VERIFIED as of today)
    2.3 ASSESSMENT_PASSED              (course assessments passed, best attempt)
    2.4 ENGAGEMENT_STREAK              (each complete 4-consecutive-week block)
    2.5 ASSESSMENT_HIGH_SCORE          (passed AND score >= 75%)
    2.6 COURSE_TIME_SPENT              (completed AND >= 50% of content duration)
    2.8 SURVEY_SUBMISSION              (one per user + course + survey)

NOT covered: 1.1 (on hold -- bulk-registered users are computed into
`bulk_registered_users_df` but NO event is created), 2.7 (on hold),
2.9 (not required).
1.2, 2.1, 2.2 need nothing.

No caps / dedup-for-points logic here: points and monthly caps are the
consumer's job. Events are only de-duplicated where the same fact would
otherwise be sent twice (same user + course, same user + survey, etc.).
"""

import findspark
findspark.init()

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("Karma Retro Events")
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

# 1.3: only users created after this date are retro-checked (telemetry history limit)
MOBILE_USERS_CREATED_AFTER = "2026-06-15"

# 2.4 / 2.6: handoff date to the continuous script. Retro only emits events
# that qualified on or before this date. None = everything up to today.
CONTINUOUS_HANDOFF_DATE = None

# 2.8: name of the course-id column in the survey CSV  (GUESS -- confirm)
SURVEY_COURSE_ID_COL = "course_id"

# ---------------------------------------------------------------------
# SOURCES
# ---------------------------------------------------------------------
userDF          = spark.read.parquet("/home/analytics/pyspark/data-res/pq_files/cache_pq/user")
userWarehouseDF = spark.read.parquet(f"{BASE_PATH}/user_detail")
telemetryDF     = spark.read.parquet(f"{BASE_PATH}/telemetry")
userEnrolmentDF = spark.read.parquet(f"{BASE_PATH}/user_enrolments")
contentDF       = spark.read.parquet(f"{BASE_PATH}/content")
userAssessmentDF = spark.read.parquet(f"{BASE_PATH}/assessment_detail")

# Read the whole folder, not one part-file: the part-file name changes on
# every refresh, the folder path does not.
userTimeSpentDF = spark.read.csv(
    "/tmp/timeSpentDetails",
    header=True, inferSchema=True,
)
surveyDF = spark.read.csv(
    "/tmp/peerValidationSubmittedDetails/part-00000-920e613d-2125-4c60-bd7f-28f7b62365e8-c000.csv",
    header=True, inferSchema=True,
)


# ---------------------------------------------------------------------
# HELPERS
# ---------------------------------------------------------------------
def build_events(df, event_type, edata_fields, version=1, keep_nulls=False):
    """df must have a user_id column. edata_fields = list of Columns, each
    aliased to the exact JSON key name expected inside data.edata.
    keep_nulls=True writes null fields as explicit nulls (e.g. "last_login": null)
    instead of dropping the key."""
    json_opts = {"ignoreNullFields": "false"} if keep_nulls else {}
    return df.select(
        F.lit(event_type).alias("event_type"),
        F.col("user_id").alias("user_id"),
        F.to_json(
            F.struct(
                F.lit(event_type).alias("eventType"),
                F.struct(F.struct(*edata_fields).alias("edata")).alias("data"),
                F.lit(version).alias("version"),
            ),
            json_opts,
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

# completed enrolments (certificate_id present & length > 5)
enrolments_completed = (
    userEnrolmentDF
    .filter(F.col("certificate_id").isNotNull() & (F.length(F.col("certificate_id")) > 5))
    .join(contentDF.select("content_id", "content_duration_minutes"), on="content_id", how="left")
)

# ---------------------------------------------------------------------
# 1.1  ON HOLD -- NO event is created.
#      Bulk-registered users (sourceCreationType contains "bulk") are only
#      computed here, so the list is ready when the event is finalised.
# ---------------------------------------------------------------------
bulk_registered_users_df = (
    userDF
    .filter(F.upper(F.col("sourceCreationType")).contains("BULK"))
    .select(F.col("userid").alias("user_id"), "sourceCreationType")
    .dropDuplicates(["user_id"])
)

# ---------------------------------------------------------------------
# 1.3  FIRST_LOGIN  -- first mobile-app login, users created after cutoff
#      last_login is sent as null for now.
#      self_registration = NOT bulk-created (assumption -- confirm).
# ---------------------------------------------------------------------
recent_users = (
    userWarehouseDF
    .filter(F.to_date(F.col("user_registration_date")) > F.lit(MOBILE_USERS_CREATED_AFTER).cast("date"))
    .select("user_id")
    .distinct()
)

first_mobile_login = (
    telemetryDF
    .filter(
        F.col("context_pdata_id").endswith("karmayogi-mobile-android")
        | F.col("context_pdata_id").endswith("karmayogi-mobile-ios")
    )
    .withColumn("event_ts", F.to_timestamp("__time"))
    .withColumn("rn", F.row_number().over(Window.partitionBy("actor_id").orderBy("event_ts")))
    .filter(F.col("rn") == 1)
    .select(F.col("actor_id").alias("user_id"), "event_ts")
)
user_src = userDF.select(F.col("userid").alias("user_id"), "sourceCreationType").dropDuplicates(["user_id"])

first_login_df = (
    recent_users
    .join(first_mobile_login, on="user_id", how="inner")
    .join(user_src, on="user_id", how="left")
    .withColumn("login_ms", (F.col("event_ts").cast("double") * 1000).cast("long"))
)

e_1_3 = build_events(
    first_login_df,
    "FIRST_LOGIN",
    [
        F.when(F.upper(F.col("sourceCreationType")).contains("BULK"), F.lit(False))
         .otherwise(F.lit(True)).alias("self_registration"),
        F.col("user_id").alias("id"),
        F.lit(None).cast("long").alias("last_login"),
        F.col("login_ms").alias("first_login"),
    ],
    version=2,
    keep_nulls=True,
)

# ---------------------------------------------------------------------
# 1.4  VERIFIED_PROFILE  -- VERIFIED as of today
# ---------------------------------------------------------------------
e_1_4 = build_events(
    userWarehouseDF
    .filter(F.upper(F.col("profile_status")) == "VERIFIED")
    .select("user_id")
    .distinct(),
    "VERIFIED_PROFILE",
    [F.col("user_id").alias("userId")],
)

# ---------------------------------------------------------------------
# 2.3  ASSESSMENT_PASSED  /  2.5  ASSESSMENT_HIGH_SCORE
# One row per (user, assessment): the HIGHEST-scoring attempt only
# (re-attempts ignored; earliest wins a tie). Course assessments only --
# no programs / CAPs.
# score = percentage = score_achieved / overall_score * 100   (ASSUMPTION)
# batchId comes from user_enrolments (the assessment table has no batch_id).
# ---------------------------------------------------------------------
w_attempt = Window.partitionBy("user_id", "assessment_id").orderBy(
    F.col("score_achieved").desc(), F.col("completion_date").asc()
)

enrol_batch = userEnrolmentDF.groupBy("user_id", "content_id").agg(F.max("batch_id").alias("batch_id"))

best_attempts = (
    userAssessmentDF
    .withColumn("rn", F.row_number().over(w_attempt))
    .filter(F.col("rn") == 1)
    .drop("rn")
    .join(contentDF.select("content_id", "content_type"), on="content_id", how="left")
    .filter(F.col("content_type") == "Course")
    .join(enrol_batch, on=["user_id", "content_id"], how="left")
    .withColumn(
        "score_pct",
        F.when(F.col("overall_score") > 0,
               F.round(F.col("score_achieved") / F.col("overall_score") * 100, 2)),
    )
)

# `pass` values assumed to be 'Pass'/'Fail' (case-insensitive) -- confirm
passed_best = best_attempts.filter(F.upper(F.col("pass")) == "PASS")

assessment_fields = [
    F.col("user_id").alias("userId"),
    F.col("content_id").alias("courseId"),
    F.col("batch_id").alias("batchId"),
    F.col("assessment_id").alias("assessmentId"),
    F.col("score_pct").alias("score"),
]

e_2_3 = build_events(passed_best, "ASSESSMENT_PASSED", assessment_fields)
e_2_5 = build_events(passed_best.filter(F.col("score_pct") >= 75), "ASSESSMENT_HIGH_SCORE", assessment_fields)

# ---------------------------------------------------------------------
# 2.4  ENGAGEMENT_STREAK  -- dates as dd-MM-yyyy
# ---------------------------------------------------------------------
streaks = build_streaks(enrolments_completed)
if CONTINUOUS_HANDOFF_DATE:
    streaks = streaks.filter(F.col("qualified_on") <= F.lit(CONTINUOUS_HANDOFF_DATE).cast("date"))

e_2_4 = build_events(
    streaks,
    "ENGAGEMENT_STREAK",
    [
        F.col("user_id").alias("userId"),
        F.date_format("start_date", "dd-MM-yyyy").alias("startDate"),
        F.date_format("end_date", "dd-MM-yyyy").alias("endDate"),
    ],
)

# ---------------------------------------------------------------------
# 2.6  COURSE_TIME_SPENT  -- completed AND time spent >= 50% of duration
#      (both sides in MINUTES)
# ---------------------------------------------------------------------
time_spent_ok = (
    enrolments_completed
    .select("user_id", "content_id", "batch_id", "content_duration_minutes", "first_certificate_generated_on")
    .join(userTimeSpentDF.select("user_id", "content_id", "total_time_spent"),
          on=["user_id", "content_id"], how="inner")
    .filter(F.col("content_duration_minutes") > 0)
    .filter(F.col("total_time_spent") >= 0.5 * F.col("content_duration_minutes"))
    .dropDuplicates(["user_id", "content_id"])
)
if CONTINUOUS_HANDOFF_DATE:
    time_spent_ok = time_spent_ok.filter(
        F.to_date("first_certificate_generated_on") <= F.lit(CONTINUOUS_HANDOFF_DATE).cast("date")
    )

e_2_6 = build_events(
    time_spent_ok,
    "COURSE_TIME_SPENT",
    [
        F.col("user_id").alias("userId"),
        F.col("content_id").alias("courseId"),
        F.col("batch_id").alias("batchId"),
    ],
)

# ---------------------------------------------------------------------
# 2.8  SURVEY_SUBMISSION  -- one per user + course + survey
# ---------------------------------------------------------------------
e_2_8 = build_events(
    surveyDF
    .select(
        F.col("submittedby").alias("user_id"),
        F.col(SURVEY_COURSE_ID_COL).alias("course_id"),
        F.col("form_id"),
    )
    .dropDuplicates(),
    "SURVEY_SUBMISSION",
    [
        F.col("user_id").alias("userId"),
        F.col("course_id").alias("courseId"),
        F.col("form_id").alias("surveyId"),
    ],
)

# ---------------------------------------------------------------------
# ALL EVENTS -> events_df (push this to Kafka)
# ---------------------------------------------------------------------
events_df = (
    e_1_3
    .unionByName(e_1_4)
    .unionByName(e_2_3)
    .unionByName(e_2_4)
    .unionByName(e_2_5)
    .unionByName(e_2_6)
    .unionByName(e_2_8)
)

events_df.groupBy("event_type").count().orderBy("event_type").show(truncate=False)
for et in ["FIRST_LOGIN", "VERIFIED_PROFILE",
           "ASSESSMENT_PASSED", "ENGAGEMENT_STREAK", "ASSESSMENT_HIGH_SCORE",
           "COURSE_TIME_SPENT", "SURVEY_SUBMISSION"]:
    events_df.filter(F.col("event_type") == et).select("value").show(2, truncate=False)

# 1.1 (on hold): bulk-registered users, computed only -- no event
print("Bulk-registered users (1.1, on hold, no event created):", bulk_registered_users_df.count())
bulk_registered_users_df.show(5, truncate=False)

# Optional: keep a copy for review before pushing
# events_df.write.mode("overwrite").parquet(f"{BASE_PATH}/karma_retro_events_parquet")

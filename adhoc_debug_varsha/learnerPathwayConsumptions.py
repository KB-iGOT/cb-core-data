"""
Standalone script: pull assessment_detail-format rows for two known course IDs,
reading from the already-materialized userAssessmentRaw parquet.

Why this exists:
  The full CourseBasedAssessmentModel warehouse pipeline joins through
  hierarchy / content / org parquet files, and a user+assessment row can get
  silently dropped at any inner join, or collapsed by the retake dedup
  window. This script reads the already-materialized raw parquet
  (userAssessmentRaw, written straight from Cassandra by your existing job),
  filters to just the two course IDs you care about (using the courseId
  embedded in the submitassessmentrequest JSON blob), and reconstructs the
  same "assessment_detail" columns without needing the hierarchy join at
  all -- so you can confirm what data actually exists independent of the
  big job.

Edit the CONFIG block below, then run with spark-submit.
"""

import findspark
findspark.init()

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.functions import (
    col, lit, when, date_format, unix_timestamp,
    get_json_object, format_string, expr,
)

# ============ CONFIG -- edit these ============
# Path to the already-written raw parquet, e.g. f"{output_base_path}/userAssessmentRaw"
USER_ASSESSMENT_RAW_PARQUET_PATH = "/home/analytics/pyspark/data-res/pq_files/cache_pq/userAssessmentRaw"

# User warehouse table -- expected to have (at least) a user id column and mdo_id.
# Adjust USER_ID_COL / USER_MDO_ID_COL below if your warehouse uses different names.
USER_WAREHOUSE_PATH = "/home/analytics/pyspark/warehouse/user_detail"
USER_ID_COL = "user_id"          # column in USER_WAREHOUSE_PATH that matches assessment userID
USER_MDO_ID_COL = "mdo_id"       # column in USER_WAREHOUSE_PATH holding the user's mdo_id

# Org hierarchy warehouse table -- expected to have mdo_id -> mdo_name mapping.
# Adjust ORG_MDO_ID_COL / ORG_MDO_NAME_COL below if your warehouse uses different names.
ORG_HIERARCHY_WAREHOUSE_PATH = "/home/analytics/pyspark/warehouse/org_hierarchy"
ORG_MDO_ID_COL = "mdo_id"
ORG_MDO_NAME_COL = "mdo_name"

OUTPUT_PATH = "/tmp/two_course_assessment_detail"   # local/hdfs path for the output CSV

COURSE_IDS = [
    "do_11461908575452364811247",   # AI for Everyone: Foundations and Real-World Applications
    "do_11461903587852288011301",   # Foundations of Cyber Safety in Public Service
]

# Hardcoded Pre/Post mapping per assessment(child) id, as specified.
ASSESSMENT_STAGE_MAP = {
    "do_114619085970915328123574": "Pre Assessment",
    "do_114619092462886912123637": "Post Assessment",
    "do_114619036304424960123104": "Pre Assessment",
    "do_114619053925482496123381": "Post Assessment",
}

# If True: collapse each user+assessment(child) down to the single best-scoring
# attempt (ties broken by most recent), matching the current warehouse job's
# behavior. If False: every SUBMITTED attempt appears as its own row.
KEEP_ONLY_BEST_ATTEMPT = True

DATE_FORMAT = "yyyy-MM-dd"
# ================================================


def duration_format(df, in_col, out_col=None):
    """Convert a seconds column into HH:MM:SS, matching the original job's helper."""
    out_col = out_col or in_col
    return df.withColumn(
        out_col,
        when(col(in_col).isNull(), lit(""))
        .otherwise(
            format_string(
                "%02d:%02d:%02d",
                expr(f"{in_col} / 3600").cast("int"),
                expr(f"{in_col} % 3600 / 60").cast("int"),
                expr(f"{in_col} % 60").cast("int"),
            )
        ),
    )


def main():
    spark = (
        SparkSession.builder
        .appName("StandaloneAssessmentDetail-TwoCourses")
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
        .config("spark.driver.memory", "140g")
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )

    print(f"Reading raw user assessment parquet from {USER_ASSESSMENT_RAW_PARQUET_PATH} ...")
    # This parquet is already written with the aliased column names shown in
    # your job (assessChildID, assessStartTime, assessEndTime, assessUserStatus,
    # userID, assessmentreadresponse, submitassessmentresponse,
    # submitassessmentrequest, assessLanguage) -- so no renaming needed here.
    raw_df = spark.read.parquet(USER_ASSESSMENT_RAW_PARQUET_PATH)

    submitted_df = raw_df.filter(col("assessUserStatus") == "SUBMITTED")
    print(f"SUBMITTED rows in raw parquet: {submitted_df.count()}")

    # ---- Pull everything we need straight out of the embedded JSON blobs.
    # Field paths verified against the raw records you shared:
    #   submitassessmentrequest: courseId
    #   assessmentreadresponse:  name, expectedDuration
    #   submitassessmentresponse: total, incorrect, blank, overallResult,
    #                              passPercentage, pass  (all top-level)
    # assessment_type is NOT parsed from JSON -- it's hardcoded via
    # ASSESSMENT_STAGE_MAP below, keyed by assessment (child) id.
    parsed_df = (
        submitted_df
        .withColumn("content_id", get_json_object(col("submitassessmentrequest"), "$.courseId"))
        .withColumn("assessment_name", get_json_object(col("assessmentreadresponse"), "$.name"))
        .withColumn("assessment_duration_sec",
                    get_json_object(col("assessmentreadresponse"), "$.expectedDuration").cast("long"))
        .withColumn("overall_score", get_json_object(col("submitassessmentresponse"), "$.total").cast("int"))
        .withColumn("number_of_incorrect_responses",
                    get_json_object(col("submitassessmentresponse"), "$.incorrect").cast("int"))
        .withColumn("unattempted_questions",
                    get_json_object(col("submitassessmentresponse"), "$.blank").cast("int"))
        .withColumn("score_achieved",
                    get_json_object(col("submitassessmentresponse"), "$.overallResult").cast("double"))
        .withColumn("cut_off_percentage",
                    get_json_object(col("submitassessmentresponse"), "$.passPercentage").cast("double"))
        .withColumn("pass_raw", get_json_object(col("submitassessmentresponse"), "$.pass"))
        .withColumn("pass", when(col("pass_raw") == "true", "Yes").otherwise("No"))
    )

    # ---- Hardcoded Pre/Post assessment_type, keyed off assessChildID (assessment_id) ----
    stage_lookup_df = spark.createDataFrame(
        [(k, v) for k, v in ASSESSMENT_STAGE_MAP.items()],
        ["assessChildID", "assessment_type"],
    )
    parsed_df = parsed_df.join(F.broadcast(stage_lookup_df), on="assessChildID", how="left")

    # ---- Filter to just the two courses ----
    filtered_df = parsed_df.filter(col("content_id").isin(COURSE_IDS))
    print(f"Rows matching the 2 course IDs: {filtered_df.count()}")
    filtered_df.groupBy("content_id").count().show(truncate=False)
    filtered_df.groupBy("content_id", "userID").count().orderBy("content_id", "userID").show(100, truncate=False)

    # ---- Retakes: count distinct attempts per user + assessment(child) id,
    # computed BEFORE any dedup so it reflects the real attempt count ----
    retakes_df = (
        filtered_df.groupBy("userID", "assessChildID")
        .agg(F.countDistinct("assessStartTime").alias("number_of_retakes"))
    )

    if KEEP_ONLY_BEST_ATTEMPT:
        w = Window.partitionBy("userID", "assessChildID").orderBy(
            col("score_achieved").desc(), col("assessEndTime").desc()
        )
        filtered_df = (
            filtered_df.withColumn("rn", F.row_number().over(w))
            .filter(col("rn") == 1)
            .drop("rn")
        )

    filtered_df = filtered_df.join(retakes_df, ["userID", "assessChildID"], "left")

    # ---- Enrich with mdo_id (from user warehouse) and mdo_name (from org hierarchy warehouse) ----
    print(f"Reading user warehouse from {USER_WAREHOUSE_PATH} ...")
    user_wh_df = (
        spark.read.parquet(USER_WAREHOUSE_PATH)
        .select(
            col(USER_ID_COL).alias("userID"),
            col(USER_MDO_ID_COL).alias("mdo_id"),
        )
        .dropDuplicates(["userID"])
    )

    print(f"Reading org hierarchy warehouse from {ORG_HIERARCHY_WAREHOUSE_PATH} ...")
    org_wh_df = (
        spark.read.parquet(ORG_HIERARCHY_WAREHOUSE_PATH)
        .select(
            col(ORG_MDO_ID_COL).alias("mdo_id"),
            col(ORG_MDO_NAME_COL).alias("mdo_name"),
        )
        .dropDuplicates(["mdo_id"])
    )

    filtered_df = (
        filtered_df
        .join(user_wh_df, on="userID", how="left")
        .join(org_wh_df, on="mdo_id", how="left")
    )

    # ---- Final shape, matching the finalAssessmentDF / assessment_detail columns,
    # with mdo_id and mdo_name inserted right after user_id ----
    result_df = (
        filtered_df
        .withColumn("time_spent_by_the_user",
                    unix_timestamp("assessEndTime") - unix_timestamp("assessStartTime"))
        .withColumn("completion_date", date_format(col("assessEndTime"), DATE_FORMAT))
        .withColumn("data_last_generated_on", date_format(F.current_timestamp(), "yyyy-MM-dd hh:mm:ss a"))
        .select(
            col("assessChildID").alias("assessment_id"),
            col("userID").alias("user_id"),
            col("mdo_id"),
            col("mdo_name"),
            col("content_id"),
            col("assessment_name"),
            col("assessment_type"),
            col("assessment_duration_sec").alias("assessment_duration"),
            col("time_spent_by_the_user"),
            col("completion_date"),
            col("score_achieved"),
            col("overall_score"),
            col("cut_off_percentage"),
            col("overall_score").alias("total_question"),
            col("number_of_incorrect_responses"),
            col("unattempted_questions"),
            col("number_of_retakes"),
            col("pass"),
            col("data_last_generated_on"),
        )
    )

    result_df = duration_format(result_df, "assessment_duration")
    result_df = duration_format(result_df, "time_spent_by_the_user")

    result_df.show(50, truncate=False)

    print(f"Writing output to {OUTPUT_PATH}")
    (
        result_df.coalesce(1)
        .write.mode("overwrite")
        .option("header", True)
        .csv(OUTPUT_PATH)
    )

    print("Done.")
    spark.stop()


if __name__ == "__main__":
    main()

import findspark
findspark.init()

from pathlib import Path
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.window import Window
from pyspark.sql.functions import (array, col, concat, concat_ws, current_date, current_timestamp,
                                   date_format, date_sub, date_add, greatest, least, get_json_object,
                                   lit, md5, row_number, struct, to_date, to_json, when,
                                   from_unixtime, coalesce)
from datetime import datetime
import sys
import os
sys.path.append(str(Path(__file__).resolve().parents[2]))

from constants.ParquetFileConstants import ParquetFileConstants
from jobs.default_config import create_config
from jobs.config import get_environment_config


class PeerValidationEligibleUsers:
    def __init__(self, spark: SparkSession, config):
        self.spark = spark
        self.config = config

    def read_postgres_table(self, table: str) -> "DataFrame":
        postgres_url = f"jdbc:postgresql://{self.config.dwPostgresHost}/{self.config.dwPostgresSchema}"
        return self.spark.read \
            .format("jdbc") \
            .option("url", postgres_url) \
            .option("dbtable", table) \
            .option("user", self.config.dwPostgresUsername) \
            .option("password", self.config.dwPostgresCredential) \
            .option("driver", "org.postgresql.Driver") \
            .load()

    def write_postgres_table(self, df, table: str, mode: str = "append"):
        postgres_url = f"jdbc:postgresql://{self.config.dwPostgresHost}/{self.config.dwPostgresSchema}?stringtype=unspecified"
        df.write \
            .format("jdbc") \
            .option("url", postgres_url) \
            .option("dbtable", table) \
            .option("user", self.config.dwPostgresUsername) \
            .option("password", self.config.dwPostgresCredential) \
            .option("driver", "org.postgresql.Driver") \
            .mode(mode) \
            .save()

    def read_form_postgres_table(self) -> "DataFrame":
        formPostgresUrl = f"jdbc:postgresql://{self.config.appPostgresHost}/form"
        raw = self.spark.read \
            .format("jdbc") \
            .option("url", formPostgresUrl) \
            .option("dbtable", self.config.dwPeerValidationFormTable) \
            .option("user", self.config.dwPostgresUsername) \
            .option("password", self.config.dwPostgresCredential) \
            .option("driver", "org.postgresql.Driver") \
            .load() \
            .filter((col("contexttype") == "peerValidationSurvey") & (col("status") == "Active"))

        # keep the latest version per (form, org)
        w = Window.partitionBy("formid", "orgid").orderBy(col("version").desc())
        raw = raw.withColumn("_rn", row_number().over(w)).filter(col("_rn") == 1).drop("_rn")

        ap = col("additionalproperties").cast("string")
        return raw.select(
            col("formid").alias("form_id"),
            col("title"),
            col("createdBy"),
            from_unixtime(col("enddate") / 1000).cast("timestamp").alias("endDate"),
            from_unixtime(col("createdat") / 1000).cast("timestamp").alias("createdDate"),
            coalesce(col("courseid"), get_json_object(ap, "$.identifier")).alias("course_id"),
            get_json_object(ap, "$.triggerAfter").cast("int").alias("min_trigger_days"),
            get_json_object(ap, "$.completionLookBack").cast("int").alias("max_trigger_days"),
            get_json_object(ap, "$.thumbnail").alias("thumbnail"),
            get_json_object(ap, "$.isSpvCreated").cast("boolean").alias("is_spv_created"),
            col("orgid").alias("form_org_id"),
        )

    def load_parquet_data(self):
        enrolmentDF = self.spark.read.parquet(ParquetFileConstants.ENROLMENT_COMPUTED_PARQUET_FILE).select(
            col("userID").alias("user_id"),
            col("courseID").alias("course_id"),
            col("firstCompletedOn"),
            col("certificateID"),
            col("dbCompletionStatus")
        ).filter(
            (col("certificateID").isNotNull()) &
            (col("certificateID") != "") &
            (col("dbCompletionStatus") == "2")
        ).withColumn(
            "firstCompletedOn_date",
            to_date(date_format(col("firstCompletedOn"), ParquetFileConstants.DATE_TIME_FORMAT))
        )
        # one completion per (user, course)
        w = Window.partitionBy("user_id", "course_id").orderBy(col("firstCompletedOn_date").asc())
        enrolmentDF = enrolmentDF.withColumn("_rn", row_number().over(w)).filter(col("_rn") == 1).drop("_rn")

        userOrgDF = self.spark.read.parquet(ParquetFileConstants.USER_ORG_COMPUTED_FILE).select(
            col("userID").alias("user_id"),
            col("userOrgID"),
            col("fullName")
        ).dropDuplicates(["user_id"])
        courseDetailsDF = self.spark.read.parquet(ParquetFileConstants.CONTENT_COMPUTED_PARQUET_FILE).select(
            col("courseID").alias("course_id"),
            col("courseName").alias("course_name")
        ).dropDuplicates(["course_id"])
        return enrolmentDF, userOrgDF, courseDetailsDF

    def filter_forms(self, forms: DataFrame, formHistoryDF: DataFrame) -> DataFrame:
        """Keep forms that have not ended. No dependence on last_processed_date here."""
        return forms.join(formHistoryDF, on="form_id", how="left") \
            .withColumn("published_date", col("createdDate").cast("date")) \
            .filter(to_date(col("endDate")) >= current_date())

    def add_trigger_windows(self, df: DataFrame) -> DataFrame:
        """
        First run (no last_processed_date):
            start = published - max_trigger_days, end = published - min_trigger_days
        Later runs:
            start = max(last_processed_date + 1, today - max_trigger_days)
            end   = min(today - min_trigger_days, endDate - min_trigger_days)
        """
        today_minus_min = date_sub(current_date(), col("min_trigger_days"))
        today_minus_max = date_sub(current_date(), col("max_trigger_days"))
        end_cap = date_sub(to_date(col("endDate")), col("min_trigger_days"))

        return df \
            .withColumn("first_trigger_start",
                        when(col("last_processed_date").isNull(),
                             date_sub(col("published_date"), col("max_trigger_days")))
                        .otherwise(greatest(date_add(col("last_processed_date"), 1), today_minus_max))) \
            .withColumn("first_trigger_end",
                        when(col("last_processed_date").isNull(),
                             date_sub(col("published_date"), col("min_trigger_days")))
                        .otherwise(least(today_minus_min, end_cap)))

    def compute_eligible_users(self, formsDF, enrolmentDF, userOrgDF, courseDetailsDF) -> DataFrame:
        return enrolmentDF.join(userOrgDF.alias("org"), on="user_id", how="left") \
            .join(formsDF.alias("forms"), on="course_id", how="inner") \
            .join(courseDetailsDF.alias("course"), on="course_id", how="left") \
            .filter(
                (
                    (col("forms.is_spv_created") == True) |
                    (
                        (col("forms.is_spv_created") == False) &
                        (col("org.userOrgID") == col("forms.form_org_id"))
                    )
                ) &
                (col("firstCompletedOn_date").between(col("forms.first_trigger_start"),
                                                      col("forms.first_trigger_end")))
            ) \
            .withColumn("notification_id", md5(concat_ws("_", col("user_id"), col("form_id"))))

    def process_data(self):
        try:
            print("Step 1: Loading queue and form state...")
            notification_queue = self.read_postgres_table(self.config.dwpeerValidationNotificationQueue) \
                .select("notification_id")
            formHistoryDF = self.read_postgres_table(self.config.dwpeerValidationFormStateTable) \
                .select("form_id", "last_processed_date")
            print("✅ Step 1 Complete")

            print("Step 2: Loading forms from Postgres...")
            formsDF = self.read_form_postgres_table()
            enrolmentDF, userOrgDF, courseDetailsDF = self.load_parquet_data()
            print("✅ Step 2 Complete")

            print("Step 3: Dropping ended forms...")
            formsDF = self.filter_forms(formsDF, formHistoryDF)
            print("✅ Step 3 Complete")

            print("Step 4: Calculating trigger windows...")
            forms = self.add_trigger_windows(formsDF)
            forms.select("form_id", "last_processed_date", "first_trigger_start",
                         "first_trigger_end", "endDate").show(100, truncate=False)
            print("✅ Step 4 Complete")

            print("Step 5: Filtering eligible users...")
            eligibleUsersDF = self.compute_eligible_users(forms, enrolmentDF, userOrgDF, courseDetailsDF)
            print("✅ Step 5 Complete")

            print("Step 6: Removing already notified users...")
            eligibleUsersDF = eligibleUsersDF.join(notification_queue, on="notification_id", how="left_anti") \
                .dropDuplicates(["notification_id"]).cache()
            print("✅ Step 6 Complete")

            print("[COUNT] Eligible (not yet queued) per form:")
            eligibleUsersDF.groupBy("form_id").count().orderBy("form_id").show(200, truncate=False)
            count = eligibleUsersDF.count()
            print(f"[COUNT] Total: {count}")

            if count == 0:
                print("Step 7 Skipped - No eligible users found for notification.")
                return

            print("Step 7: Building payload and saving to queue...")
            queueDF = eligibleUsersDF.withColumn(
                "payload",
                to_json(
                    struct(
                        col("user_id"),
                        lit("IN_APP").alias("type"),
                        lit("PEER_VALIDATION").alias("category"),
                        lit("PEER_VALIDATION").alias("sub_type"),
                        lit("SYSTEM_CREATED").alias("source"),
                        lit("PEER_EVALUATION_ASSIGNED").alias("sub_category"),
                        struct(
                            array(
                                struct(
                                    col("form_id").alias("formId"),
                                    col("course_id").alias("contextId"),
                                    col("course_name").alias("courseName"),
                                    lit(False).alias("isSurveySubmitted"),
                                    date_format(col("firstCompletedOn_date"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("completionDate"),
                                    col("createdBy").alias("surveyCreatedById"),
                                    col("title").alias("surveyName"),
                                    date_format(col("endDate"), "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("surveyEndDate"),
                                    col("fullName").alias("learnerName"),
                                    col("form_org_id").alias("contextOrgId"),
                                    col("thumbnail")
                                )
                            ).alias("data"),
                            concat(lit("Peer validation survey is now available for '"),
                                   col("course_name"), lit("'.")).alias("body")
                        ).alias("message")
                    )
                )
            ).withColumn("status", lit("PENDING")) \
             .withColumn("error_message", lit(None).cast("string")) \
             .withColumn("created_at", current_timestamp()) \
             .withColumn("updated_at", current_timestamp()) \
             .select(
                col("notification_id").cast("string"),
                col("user_id").cast("string"),
                lit("PEER_VALIDATION").alias("event_type").cast("string"),
                col("form_id").cast("string"),
                col("course_id").cast("string"),
                col("course_name").cast("string"),
                col("firstCompletedOn_date").alias("first_completed_on").cast("timestamp"),
                col("status").cast("string"),
                col("error_message").cast("string"),
                col("payload").cast("string"),
                col("first_trigger_end").cast("timestamp"),
                col("created_at").cast("timestamp"),
                col("updated_at").cast("timestamp")
            )
            self.write_postgres_table(queueDF, self.config.dwpeerValidationNotificationQueue, mode="append")
            print(f"✅ Step 7 Complete - {count} notifications inserted into queue.")
            eligibleUsersDF.unpersist()

        except Exception as e:
            print(f"❌ Error: {str(e)}")
            raise


def main():
    os.environ[
        'PYSPARK_SUBMIT_ARGS'] = '--packages com.datastax.spark:spark-cassandra-connector_2.12:3.4.1,org.elasticsearch:elasticsearch-spark-30_2.12:8.11.0,org.postgresql:postgresql:42.6.0 pyspark-shell'

    spark = SparkSession.builder \
        .appName("Peer Validation Eligible Users Model") \
        .config("spark.sql.shuffle.partitions", "200") \
        .config("spark.executor.memory", "18g") \
        .config("spark.driver.memory", "60g") \
        .config("spark.driver.maxResultSize", "3g") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
        .getOrCreate()

    start_time = datetime.now()
    print(f"[START] Peer Validation Eligible Users started at: {start_time.strftime('%Y-%m-%d %H:%M:%S')}")
    config_dict = get_environment_config()
    config = create_config(config_dict)
    model = PeerValidationEligibleUsers(spark, config)
    model.process_data()
    end_time = datetime.now()
    print(f"[END] Completed at: {end_time.strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"[INFO] Total duration: {end_time - start_time}")
    spark.stop()


if __name__ == "__main__":
    main()
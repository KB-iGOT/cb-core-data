import findspark
findspark.init()
from datetime import datetime
import sys
from pathlib import Path
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import pyspark.sql.functions as F

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    BooleanType,
    FloatType,
    DoubleType,
    ArrayType
)
from pyspark import StorageLevel
import logging

sys.path.append(str(Path(__file__).resolve().parents[2]))

from constants.ParquetFileConstants import ParquetFileConstants
from jobs.config import get_environment_config
from jobs.default_config import create_config
from dfutil.utils import utils
from util import schemas

class DataExhaustModel:
    @staticmethod
    def duration_format(df, in_col, out_col=None):
        out_col_name = out_col if out_col is not None else in_col
        
        return df.withColumn(out_col_name,
            when(col(in_col).isNull(), lit(""))
            .otherwise(
                format_string("%02d:%02d:%02d",
                    expr(f"{in_col} / 3600").cast("int"),
                    expr(f"{in_col} % 3600 / 60").cast("int"),
                    expr(f"{in_col} % 60").cast("int")
                )
            )
        )
    
    def __init__(self, spark: SparkSession, config: dict):
        self.spark = spark
        self.config = config
        self.logger = logging.getLogger(__name__)
        
        log_level = getattr(logging, 'INFO')
        self.logger.setLevel(log_level)
        
    def read_cassandra_table(self, keyspace: str, table: str) -> "DataFrame":
        """Read data from Cassandra table"""
        return self.spark.read \
            .format("org.apache.spark.sql.cassandra") \
            .options(table=table, keyspace=keyspace) \
            .load()
    

    def process_data(self, output_base_path: str = None):
        """
        Main processing method - optimized for performance
        """
        try:
            '''enrolment_df = self.read_cassandra_table("sunbird_courses", "user_external_training_enrolments")
            print(enrolment_df.count())
            print(enrolment_df.select("contextid").distinct().count())

            fields_events = ["identifier", "name", "createdFor"]
            array_fields_events = ["createdFor"]

            fields_clause_events = ",".join([f'"{f}"' for f in fields_events])

            event_query = f
            {{
                "_source": [{fields_clause_events}],
                "query": {{
                "bool": {{
                "must": [
                        {{
                    "match": {{
                        "objectType.raw": "Event"
                             }}
                        }},
                        {{
                    "match": {{
                        "resourceType": "externalTraining"
                             }}
                        }},
                        {{
                    "match": {{
                        "status": "Live"
                             }}
                        }}
                       ]
                      }}
                    }}
                  }}

            event_data_df = utils.read_elasticsearch_data(
                self.spark,
                "10.175.5.10",
                "9200",
                "compositesearch",
                 event_query,
                 fields_events,
                 array_fields_events)

            event_data_df.show()

            events_df = (event_data_df
            .withColumn("org_id", F.explode("createdFor"))
            .select("org_id", "identifier", "name"))

            # User count per identifier
            user_counts_df = (enrolment_df.groupBy("contextid").agg(F.countDistinct("userid").alias("user_count")))

            # LEFT JOIN from ES data
            result_df = (events_df.alias("e").join(user_counts_df.alias("u"), F.col("e.identifier") == F.col("u.contextid"), "left")
               .select(
                   F.col("e.org_id"),
                   F.col("e.identifier"),
                   F.col("e.name"),
                   F.coalesce(F.col("u.user_count"), F.lit(0)).alias("user_count")).orderBy("org_id", "name"))

            result_df.show(30, truncate=False)
            '''
            esContentDF = self.spark.read.parquet("/home/analytics/pyspark/data-res/pq_files/cache_pq/esContent")
            externalContentDF = self.spark.read.parquet("/home/analytics/pyspark/data-res/pq_files/cache_pq/externalContent")
            event_details = self.spark.read.parquet("/home/analytics/pyspark/warehouse/event_details/*.parquet")


            externalCourseEnrolments_df = self.spark.read.parquet("/home/analytics/pyspark/data-res/pq_files/cache_pq/externalCourseEnrolments")

            eventEnrolmentDetails_df = self.read_cassandra_table(
                "sunbird_courses",
                "user_entity_enrolments"
            )


            enrolment_df = self.spark.read.parquet("/home/analytics/pyspark/data-res/pq_files/cache_pq/enrolment")

            # ------------------------------------------------------------------
            # STRIP COLUMN NAMES
            # ------------------------------------------------------------------

            externalCourseEnrolments_df = externalCourseEnrolments_df.toDF(
                *[c.strip() for c in externalCourseEnrolments_df.columns]
            )
            eventEnrolmentDetails_df = eventEnrolmentDetails_df.toDF(
                *[c.strip() for c in eventEnrolmentDetails_df.columns]
            )
            enrolment_df = enrolment_df.toDF(
                *[c.strip() for c in enrolment_df.columns]
            )

            externalCourseEnrolments_df.printSchema()
            eventEnrolmentDetails_df.printSchema()
            enrolment_df.printSchema()

            # ------------------------------------------------------------------
            # PARSE issued_certificates
            # ------------------------------------------------------------------

            externalCourseEnrolments_df = externalCourseEnrolments_df.withColumn(
                "issued_certificates",
                from_json(F.trim(col("issued_certificates")), ArrayType(StringType()))
            )

            eventEnrolmentDetails_df = eventEnrolmentDetails_df.withColumn(
                "issued_certificates",
                from_json(F.trim(col("issued_certificates")), ArrayType(StringType()))
            )

            enrolment_df = enrolment_df.withColumn(
                "issued_certificates",
                from_json(F.trim(col("issued_certificates")), ArrayType(StringType()))
            )
            enrolment_df = enrolment_df.withColumn("courseid", F.trim(col("courseid")))
            externalCourseEnrolments_df = externalCourseEnrolments_df.withColumn("courseid", F.trim(col("courseid")))

            lrc_schema = StructType([
                StructField("max_size", DoubleType(), True),
                StructField("current", ArrayType(StringType()), True),
                StructField("duration", DoubleType(), True),
                StructField("stateMetaData", DoubleType(), True),
                StructField("mimeType", StringType(), True)
            ])

            eventEnrolmentDetails_df = eventEnrolmentDetails_df.withColumn(
                "lrc_progressdetails_parsed",
                from_json(F.trim(col("lrc_progressdetails")), lrc_schema)
            ).withColumn(
                "event_duration_seconds",
                col("lrc_progressdetails_parsed.duration")
            )

            # ------------------------------------------------------------------
            # INSPECT esContent CATEGORIES
            # ------------------------------------------------------------------

            print("esContent columns:")
            print(esContentDF.columns)

            has_category        = "category"        in esContentDF.columns
            has_primaryCategory = "primaryCategory" in esContentDF.columns

            print(f"\n  has 'category'        : {has_category}")
            print(f"  has 'primaryCategory' : {has_primaryCategory}")

            if has_primaryCategory:
                print("\nDistinct primaryCategory values:")
                esContentDF.select("primaryCategory").distinct().show(100, truncate=False)

            if has_category:
                print("\nDistinct category values:")
                esContentDF.select("category").distinct().show(100, truncate=False)

            # ------------------------------------------------------------------
            # PROGRAM CATEGORIES TO EXCLUDE
            # ------------------------------------------------------------------

            EXCLUDE_CATEGORIES = ["Program", "Blended Program", "Curated Program", "CuratedCollections"]

            # ------------------------------------------------------------------
            # COURSE ENROLMENTS
            # ------------------------------------------------------------------

            course_enrolments = enrolment_df \
                .filter(
                    (col("status") == 2) &
                    col("issued_certificates").isNotNull() &
                    (F.size(col("issued_certificates")) > 0)
                ) \
                .select(
                    col("userid"),
                    col("courseid").alias("identifier")
                ) \
                .distinct()

            # ------------------------------------------------------------------
            # EXTERNAL COURSE ENROLMENTS
            # ------------------------------------------------------------------

            external_course_enrolments = externalCourseEnrolments_df \
                .filter(
                    (col("status") == 2) &
                    col("issued_certificates").isNotNull() &
                    (F.size(col("issued_certificates")) > 0)
                ) \
                .select(
                    col("userid"),
                    col("courseid").alias("identifier")
                ) \
                .distinct()

            # ------------------------------------------------------------------
            # NORMAL COURSE DURATIONS — with primaryCategory for filtering
            # ------------------------------------------------------------------

            course_duration_details_df = course_enrolments \
                .join(
                    esContentDF.select(
                        "identifier",
                        F.col("duration").cast("double").alias("duration_seconds"),
                        "primaryCategory"
                    ),
                    "identifier",
                    "left"
                ) \
                .fillna(0, ["duration_seconds"])

            # Zero out duration for excluded categories
            course_duration_details_df = course_duration_details_df \
                .withColumn(
                    "duration_seconds_excl",
                    when(
                        col("primaryCategory").isin(EXCLUDE_CATEGORIES),
                        lit(0.0)
                    ).otherwise(col("duration_seconds"))
                )

            # ------------------------------------------------------------------
            # EXTERNAL COURSE DURATIONS
            # duration in cios_data is already SECONDS
            # external content treated as Course — always counted in both columns
            # ------------------------------------------------------------------

            external_content_duration_df = externalContentDF.select(
                col("content_id").alias("identifier"),
                F.get_json_object(
                    col("cios_data"),
                    "$.content.duration"
                ).cast("double").alias("duration_seconds")
            ).fillna(0, ["duration_seconds"])

            external_course_duration_details_df = external_course_enrolments \
                .join(external_content_duration_df, "identifier", "left") \
                .fillna(0, ["duration_seconds"]) \
                .withColumn("primaryCategory", lit("Course")) \
                .withColumn("duration_seconds_excl", col("duration_seconds"))  # always counted

            external_course_duration_details_df.show(truncate=False)

            # ------------------------------------------------------------------
            # COMBINE NORMAL + EXTERNAL
            # ------------------------------------------------------------------

            all_course_duration_details_df = (
                course_duration_details_df
                    .select("userid", "identifier", "duration_seconds", "duration_seconds_excl")
                .unionByName(
                    external_course_duration_details_df
                        .select("userid", "identifier", "duration_seconds", "duration_seconds_excl")
                )
                .dropDuplicates(["userid", "identifier"])
            )

            # ------------------------------------------------------------------
            # COURSE LEARNING HOURS — total and excl
            # ------------------------------------------------------------------

            course_duration_df = all_course_duration_details_df \
                .groupBy("userid") \
                .agg(
                    F.sum("duration_seconds").alias("course_duration_seconds"),
                    F.sum("duration_seconds_excl").alias("course_duration_seconds_excl")
                )

            course_duration_df.show(truncate=False)

            # ------------------------------------------------------------------
            # EVENT LEARNING HOURS
            # events are always included in both total and excl
            # ------------------------------------------------------------------

            event_duration_df = eventEnrolmentDetails_df \
                .filter(
                    (col("status") == 2) &
                    col("event_duration_seconds").isNotNull() &
                    (col("event_duration_seconds") > 0)
                ) \
                .groupBy("userid") \
                .agg(
                    F.sum(col("event_duration_seconds")).alias("event_duration_seconds")
                )

            event_duration_df.show(truncate=False)

            # ------------------------------------------------------------------
            # FINAL LEARNING HOURS
            # total         = all courses + events
            # learning_hours_excl = Course + Standalone Assessment courses only + events
            # ------------------------------------------------------------------

            learning_hours_df = course_duration_df \
                .join(event_duration_df, "userid", "full_outer") \
                .fillna(0, ["course_duration_seconds", "course_duration_seconds_excl", "event_duration_seconds"]) \
                .withColumn(
                    "total_seconds",
                    col("course_duration_seconds") + col("event_duration_seconds")
                ) \
                .withColumn(
                    "total_seconds_excl",
                    col("course_duration_seconds_excl") + col("event_duration_seconds")
                ) \
                .withColumn("learning_hours",      F.round(col("total_seconds")      / 3600.0, 2)) \
                .withColumn("learning_hours_excl", F.round(col("total_seconds_excl") / 3600.0, 2)) \
                .select("userid", "learning_hours", "learning_hours_excl")

            learning_hours_df.show(truncate=False)

            # ------------------------------------------------------------------
            # SHOW THE 2 USERS
            # ------------------------------------------------------------------

            learning_hours_df \
                .filter(
                    col("userid").isin(
                        "68829e90-2a5d-4fcb-b84a-825f89aa6655",
                        "7962b427-da97-495e-95d0-77088ce5a65b"
                    )
                ) \
                .show(truncate=False)

            # ------------------------------------------------------------------
            # STATS — users where hours differ + average difference
            # ------------------------------------------------------------------

            diff_df = learning_hours_df \
                .filter(col("learning_hours") != col("learning_hours_excl")) \
                .withColumn("diff_hours", col("learning_hours") - col("learning_hours_excl"))

            users_with_diff = diff_df.count()
            avg_diff = diff_df.agg(F.round(F.avg("diff_hours"), 2).alias("avg_diff_hours")).collect()[0]["avg_diff_hours"]

            print(f"\n  Users where total vs excl learning hours differ : {users_with_diff}")
            print(f"  Average difference in hours (among those users) : {avg_diff}")

            # ------------------------------------------------------------------
            # OPTIONAL DEBUG — MISSING DURATIONS
            # ------------------------------------------------------------------

            all_course_duration_details_df \
                .filter(
                    col("userid").isin(
                        "68829e90-2a5d-4fcb-b84a-825f89aa6655",
                        "7962b427-da97-495e-95d0-77088ce5a65b"
                    )
                ) \
                .filter(
                    col("duration_seconds").isNull() |
                    (col("duration_seconds") <= 0)
                ) \
                .show(100, truncate=False)

            # ------------------------------------------------------------------
            # WRITE PARQUET
            # ------------------------------------------------------------------

            learning_hours_df \
                .coalesce(1) \
                .write \
                .mode("overwrite") \
                .parquet("/tmp/portal_learning_hours")

            print("Written to /tmp/portal_learning_hours")'''    
                        
        except Exception as e:
            self.logger.error(f"Error occurred during DataExhaustModel processing: {str(e)}")
            raise e


def create_spark_session_with_packages(config):
    # Set environment variables for PySpark to find packages
    os.environ['PYSPARK_SUBMIT_ARGS'] = '--packages com.datastax.spark:spark-cassandra-connector_2.12:3.4.1,org.elasticsearch:elasticsearch-spark-30_2.12:8.11.0,org.postgresql:postgresql:42.6.0 pyspark-shell'
    
    spark = SparkSession.builder \
        .appName('DataExhaustModel') \
        .master("local[*]") \
        .config("spark.executor.memory", '42g') \
        .config("spark.driver.memory", '18g') \
        .config("spark.executor.memoryFraction", '0.7') \
        .config("spark.storage.memoryFraction", '0.2') \
        .config("spark.storage.unrollFraction", "0.1") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.adaptive.skewJoin.enabled", "true") \
        .config("spark.sql.parquet.compression.codec", 'snappy') \
        .config("spark.sql.legacy.json.allowEmptyString.enabled", "true") \
        .config("spark.sql.caseSensitive", "true") \
        .config("spark.cassandra.connection.host", config.sparkCassandraConnectionHost) \
        .config("spark.cassandra.connection.port", '9042') \
        .config("spark.cassandra.output.batch.size.rows", '10000') \
        .config("spark.cassandra.connection.keepAliveMS", "60000") \
        .config("spark.cassandra.connection.timeoutMS", '30000') \
        .config("spark.cassandra.read.timeoutMS", '30000') \
        .config("es.nodes", config.sparkElasticsearchConnectionHost) \
        .config("es.port", config.sparkElasticsearchConnectionPort) \
        .config("es.index.auto.create", "false") \
        .config("es.nodes.wan.only", "true") \
        .config("es.nodes.discovery", "false") \
        .getOrCreate()
    
    return spark


def main():
    config_dict = get_environment_config()
    config = create_config(config_dict)
    
    # Initialize Spark Session with optimizations from config
    spark = create_spark_session_with_packages(config)
    
    # Set up logging
    logging.basicConfig(
        level=getattr(logging, 'INFO'), 
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    logger = logging.getLogger(__name__)
    
    logger.info(f"Starting Data Exhaust processing")
    
    # Initialize and run the model
    model = DataExhaustModel(spark, config)
    
    output_path = getattr(config, 'baseCachePath', '/home/analytics/pyspark/data-res/pq_files/cache_pq/')
    start_time = datetime.now()
    
    logger.info(f"[START] Data Exhaust processing started at: {start_time.strftime('%Y-%m-%d %H:%M:%S')}")
    logger.info(f"Output path: {output_path}")
    
    try:
        model.process_data(output_path)
        end_time = datetime.now()
        duration = end_time - start_time
        logger.info(f"[END] Data Exhaust processing completed at: {end_time.strftime('%Y-%m-%d %H:%M:%S')}")
        logger.info(f"[INFO] Total duration: {duration}")
        
    except Exception as e:
        logger.error(f"Data Exhaust processing failed: {str(e)}")
        raise e
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

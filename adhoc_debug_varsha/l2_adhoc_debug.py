import findspark
findspark.init()
import sys
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, coalesce, lit, upper, concat, exists, split,
    current_timestamp, date_format, from_unixtime, concat_ws, from_json, explode, trim, first, expr,
    sum as F_sum, get_json_object, size as F_size, bround, regexp_extract, broadcast
)
from concurrent.futures import ThreadPoolExecutor, as_completed
from pyspark.sql.functions import collect_set
from pyspark.sql.types import ArrayType, StructType, StructField, StringType
import os
import time
from datetime import datetime
from pyspark.errors import AnalysisException

# Add parent directory to sys.path for importing project-specific modules
sys.path.append(str(Path(__file__).resolve().parents[2]))

# Import reusable utilities from project
from constants.ParquetFileConstants import ParquetFileConstants
from dfutil.user import userDFUtil
from util import schemas
from dfutil.dfexport import dfexportutil
from dfutil.enrolment.enrolmentDFUtil import withUserCourseCompletionStatusColumn
from jobs.default_config import create_config
from jobs.config import get_environment_config

# Initialize Spark
spark = SparkSession.builder \
    .appName("UserReportGenerator") \
    .config("spark.executor.memory", "25g") \
    .config("spark.driver.memory", "15g") \
    .config("spark.sql.caseSensitive", "true") \
    .config("spark.sql.shuffle.partitions", "64") \
    .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
    .getOrCreate()

print("✅ Spark Session initialized")

from pyspark.sql.functions import col, from_json, explode, regexp_replace
uid = "a1c09326-adbd-494c-beff-2da243ec5019"

raw = spark.read.parquet(ParquetFileConstants.ENROLMENT_COMPUTED_PARQUET_FILE).filter(col("userID") == uid)
print(raw.columns)   # look for completionPercentage or similar

# A: raw rows, no filters
raw.select("courseID", "enrolment_status", "dbCompletionStatus", "courseProgress",
           *[c for c in raw.columns if "ercent" in c.lower()]).show(truncate=False)

# B: after ACBP's status filter
a = raw.filter(col("enrolment_status") == "enrolled")
print("after enrolment_status filter:", a.count(), "of", raw.count())

from pyspark.sql.types import StructType, StructField, StringType, BooleanType
from pyspark.sql.functions import col, from_json, explode, regexp_replace, broadcast
import duckdb

uid = "a1c09326-adbd-494c-beff-2da243ec5019"
course_schema = StructType([StructField("identifier", StringType(), True),
                            StructField("mandatory", BooleanType(), True)])
rx = r"^\s*\[|\]\s*$|\s+"

# C: Live-course semi-join, exactly as in ACBPModel
liveCourseIDsDF = (spark.read.parquet(ParquetFileConstants.ACBP_SELECT_FILE)
                   .filter(col("acbpStatus") == "Live")
                   .select(explode(col("acbpCourseIDList")).alias("c"))
                   .select(regexp_replace(from_json(col("c"), course_schema)["identifier"], rx, "").alias("courseID"))
                   .na.drop().distinct())
b = a.join(broadcast(liveCourseIDsDF), ["courseID"], "left_semi")
print("after live-course semi-join:", b.count())

# D: this user's plan rows, as ACBP builds them; compare these course IDs with the enrolment IDs
acbp = (spark.read.parquet(ParquetFileConstants.ACBP_COMPUTED_FILE)
        .filter((col("userID") == uid) & (col("acbpStatus") == "Live"))
        .withColumn("raw", explode(col("acbpCourseIDList")))
        .withColumn("courseID", regexp_replace(from_json(col("raw"), course_schema)["identifier"], rx, "")))
acbp.select("acbpID", "isapar", "raw", "courseID").show(truncate=False)

# E: join exactly as ACBP does
acbp.join(b.select("courseID", "userID", "courseProgress"), ["courseID", "userID"], "left") \
    .select("courseID", "courseProgress").show(truncate=False)

# F: what the uploaded file actually holds
print(duckdb.sql(f"""SELECT content_id, content_progress_percentage
    FROM read_parquet('/home/analytics/pyspark/warehouse/apar_cbp_enrollment/part-*.parquet')
    WHERE user_id = '{uid}'""").df())

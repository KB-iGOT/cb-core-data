
import findspark
findspark.init()
import json
import logging
import os
import re
import shutil
import sys
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Tuple

from pyspark import StorageLevel
from pyspark.sql import Column, DataFrame, Row, SparkSession
from pyspark.sql.functions import col, from_json, lit, udf
from pyspark.sql.types import StringType, StructField, StructType

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

sys.path.append(str(Path(__file__).resolve().parents[2]))

from jobs.default_config import create_config
from jobs.config import get_environment_config
from dfutil.utils import utils


class SurveyStatusReportModel:
    """PySpark port of the Scala StatusReportModel (survey completed-submissions report)."""

    REPORT_CONFIG_NAME = "surveyStatusReport"
    DATASOURCE = "sl-survey-meta"
    REPORT_FOLDER = "SurveyCompletedSubmissionsReport"
    DRUID_LIMIT = 1000000

    def __init__(self, spark: SparkSession, config: Any):
        self.spark = spark
        self.config = config

    def name(self) -> str:
        return "SurveyStatusReportModel"

    # ------------------------------------------------------------------
    # Report configuration (MongoDB)
    # ------------------------------------------------------------------
    def read_mongo_collection(self, collection: str) -> DataFrame:
        return (self.spark.read
                .format("mongo")
                .option("uri", f"mongodb://{self.config.mlSparkMongoConnectionHost}:27017")
                .option("database", self.config.mlMongoDatabase)
                .option("collection", collection)
                .load())

    def get_report_config(self, report_name: str) -> Row:
        """Fetch the configuration document for a report."""
        rows = (self.read_mongo_collection(self.config.reportConfigCollection)
                .filter(col("report") == report_name)
                .take(1))
        if not rows:
            raise ValueError(f"No configuration found for report: {report_name}")
        return rows[0]

    @staticmethod
    def parse_report_config(config_row: Row) -> Tuple[Dict[str, str], Dict[str, str], List[str]]:
        """
        Extract (reportColumns, userProfileColumns, sortingColumns).

        Handles 'config' stored as a JSON string, as a nested document, or with
        its fields at the top level of the document.
        """
        document = config_row.asDict(recursive=True)
        config = document.get("config") or document
        if isinstance(config, str):
            config = json.loads(config)

        if not config.get("reportColumns") or not config.get("sortingColumns"):
            raise ValueError(f"Unable to parse config from MongoDB. Structure: {document}")

        def non_null(columns):
            # Spark infers one schema for the whole collection, so a nested document
            # also carries the other reports' columns, with null values. Drop those.
            return {k: v for k, v in (columns or {}).items() if v is not None}

        sorting_columns = [c.strip() for c in config["sortingColumns"].split(",")]
        return (non_null(config["reportColumns"]),
                non_null(config.get("userProfileColumns")),
                sorting_columns)

    # ------------------------------------------------------------------
    # Solutions
    # ------------------------------------------------------------------
    @staticmethod
    def parse_solution_ids(solution_ids: str) -> List[Tuple[str, str]]:
        """Parse "id1:name1,id2:name2" (name optional) into (id, name) pairs."""
        solutions = []
        for item in solution_ids.split(","):
            item = item.strip()
            if not item:
                continue
            solution_id, separator, solution_name = item.partition(":")
            solutions.append((solution_id.strip(), solution_name.strip() if separator else solution_id))
        return solutions

    def load_all_unique_solution_ids(self) -> List[Tuple[str, str]]:
        query = f'SELECT DISTINCT solutionId, solutionName FROM "{self.DATASOURCE}"'
        df = utils.druidDFOption(query, self.config.mlSparkDruidRouterHost, limit=self.DRUID_LIMIT)
        if df is None:
            return []
        return [(row["solutionId"], row["solutionName"]) for row in df.collect()]

    def get_solutions_end_date(self, solution_ids: List[str]) -> List[Row]:
        """Get solutionId, solutionName and endDate from the MongoDB solutions collection."""
        return (self.read_mongo_collection("solutions")
                .filter(col("solutionId").isin(solution_ids))
                .select("solutionId", "solutionName", "endDate")
                .collect())

    def is_solution_within_report_date(self, end_date: str) -> bool:
        """True if the solution is still active or ended within the grace period."""
        cutoff = datetime.now().date() - timedelta(days=int(self.config.gracePeriod))
        return datetime.strptime(end_date, "%Y-%m-%d").date() >= cutoff

    def get_active_solutions(self) -> List[Tuple[str, str]]:
        """All solutions in Druid whose end date passes the grace-period check."""
        solution_ids = [solution_id for solution_id, _ in self.load_all_unique_solution_ids()]
        if not solution_ids:
            return []

        logger.info("Query mongodb to get solution end-date for all the unique solutionId's")
        active = []
        for row in self.get_solutions_end_date(solution_ids):
            solution_id = row["solutionId"]
            if row["endDate"] is None:
                logger.info(f"End Date for solutionId: {solution_id} is NULL, Hence skipping generating the report for this ID")
                continue
            # Works for date, datetime and ISO-string values
            end_date = str(row["endDate"])[:10]
            if self.is_solution_within_report_date(end_date):
                logger.info(f"Solution with Id {solution_id} will end on {end_date}")
                active.append((solution_id, row["solutionName"]))
            else:
                logger.info(f"Solution with Id {solution_id} has ended on {end_date} date, Hence not generating the report for this ID")
        return active

    def get_solutions_to_process(self) -> List[Tuple[str, str]]:
        configured_ids = getattr(self.config, "solutionIDs", None)
        if configured_ids and configured_ids.strip():
            logger.info("Processing report requests from the configurations")
            return self.parse_solution_ids(configured_ids)

        logger.info("Processing report requests for all solutionId's")
        if getattr(self.config, "includeExpiredSolutionIDs", False):
            logger.info("Generating report for all the expired solutionId's also")
            return self.load_all_unique_solution_ids()
        return self.get_active_solutions()

    # ------------------------------------------------------------------
    # DataFrame transformations
    # ------------------------------------------------------------------
    def add_evidence_base_url(self, df: DataFrame) -> DataFrame:
        """Prefix every evidence path with the configured base URL."""
        if "evidences" not in df.columns:
            return df

        base_url = self.config.baseUrlForEvidences

        @udf(returnType=StringType())
        def add_base_url(evidences):
            if evidences and evidences.strip():
                return ",".join(f"{base_url}{url}" for url in evidences.split(", ") if url)
            return evidences

        return df.withColumn("evidences", add_base_url(col("evidences")))

    @staticmethod
    def process_profile_data(df: DataFrame, profile_schema: StructType,
                             required_csv_columns: List[Column]) -> DataFrame:
        """Parse the userProfile JSON and select the renamed report columns."""
        if "userProfile" in df.columns:
            parsed_profile = from_json(col("userProfile"), profile_schema)
        else:
            # Must be a struct (not a string) so that parsedProfile.<key> resolves to null
            parsed_profile = lit(None).cast(profile_schema)
        return df.withColumn("parsedProfile", parsed_profile).select(*required_csv_columns)

    @staticmethod
    def validate_columns(df: DataFrame, required_columns: List[str]) -> bool:
        missing_columns = set(required_columns) - set(df.columns)
        if missing_columns:
            logger.error(f"Missing columns: {missing_columns}")
            return False
        return True

    # ------------------------------------------------------------------
    # CSV output
    # ------------------------------------------------------------------
    @staticmethod
    def write_csv_part(df: DataFrame, output_dir: str) -> None:
        """Append one batch to the report folder as a part file."""
        (df.coalesce(1).write
         .mode("append")
         .option("header", "true")
         .option("encoding", "UTF-8")
         .csv(output_dir))

    @staticmethod
    def delete_part_files(output_dir: str) -> None:
        for part_file in Path(output_dir).glob("part-*.csv"):
            part_file.unlink()

    @staticmethod
    def combine_csv_files(input_dir: str, output_file: str) -> None:
        """Merge all part-*.csv files into one CSV with a single header, then delete them."""
        part_files = sorted(Path(input_dir).glob("part-*.csv"))
        if not part_files:
            logger.warning(f"No part CSV files found in {input_dir}")
            return

        with open(output_file, "w", encoding="utf-8", newline="") as outfile:
            for index, part_file in enumerate(part_files):
                with open(part_file, "r", encoding="utf-8", newline="") as infile:
                    header = infile.readline()
                    if index == 0:
                        outfile.write(header)
                    shutil.copyfileobj(infile, outfile)

        for part_file in part_files:
            part_file.unlink()
        logger.info(f"Combined {len(part_files)} CSV files into {output_file}")

    # ------------------------------------------------------------------
    # Report generation
    # ------------------------------------------------------------------
    def generate_survey_status_report(self, solution_id: str, solution_name: str,
                                      columns_to_query: str, batch_size: int, output_dir: str,
                                      profile_schema: StructType,
                                      required_csv_columns: List[Column],
                                      sorting_columns: List[str]) -> None:
        """Query one solution in batches of submissions and write a single combined CSV."""
        logger.info(f"Started processing report request for solutionId: {solution_id}")
        druid_host = self.config.mlSparkDruidRouterHost

        # Parts left by an earlier failed run would otherwise be merged into this solution's CSV
        self.delete_part_files(output_dir)

        ids_df = utils.druidDFOption(
            f"SELECT DISTINCT surveySubmissionId FROM \"{self.DATASOURCE}\" WHERE solutionId='{solution_id}'",
            druid_host, limit=self.DRUID_LIMIT)
        submission_ids = [] if ids_df is None else [
            row["surveySubmissionId"] for row in ids_df.collect() if row["surveySubmissionId"] is not None]
        if not submission_ids:
            logger.warning(f"No survey submissions found for solutionId: {solution_id}")
            return
        logger.info(f"Total {len(submission_ids)} Survey Submissions for solutionId: {solution_id}")

        batch_count = 0
        for start in range(0, len(submission_ids), batch_size):
            batch_count += 1
            ids_string = "','".join(submission_ids[start:start + batch_size])
            batch_df = utils.druidDFOption(
                f"SELECT {columns_to_query} FROM \"{self.DATASOURCE}\" "
                f"WHERE solutionId='{solution_id}' AND surveySubmissionId IN ('{ids_string}')",
                druid_host, limit=self.DRUID_LIMIT)
            if batch_df is None:
                logger.warning(f"Batch {batch_count}: No data returned for solutionId: {solution_id}")
                continue

            batch_df.persist(StorageLevel.DISK_ONLY)
            try:
                final_df = self.process_profile_data(
                    self.add_evidence_base_url(batch_df), profile_schema, required_csv_columns)

                if self.validate_columns(final_df, sorting_columns):
                    # sortingColumns defines the column order of the CSV
                    self.write_csv_part(final_df.select(*sorting_columns), output_dir)
                    logger.info(f"Batch: {batch_count}, Successfully generated survey status csv report for solutionId: {solution_id}")
                else:
                    logger.error(f"Error occurred while matching the data frame columns with config sort columns for solutionId: {solution_id}")
            finally:
                batch_df.unpersist()

        logger.info(f"Total {batch_count} batches processed for solutionId: {solution_id}")

        clean_name = re.sub(r"[^a-zA-Z0-9\s]", "", solution_name or "")
        clean_name = re.sub(r"\s+", " ", clean_name).strip()
        self.combine_csv_files(output_dir, f"{output_dir}/{clean_name}-{solution_id}.csv")
        logger.info(f"-------------- Finished Survey Status CSV For SolutionId: {solution_id} --------------")

    def process_data(self) -> None:
        """Generate the status report for every requested solution, then zip and sync."""
        today = datetime.now().strftime("%Y-%m-%d")

        logger.info("Querying mongo database to get report configurations")
        report_columns_map, profile_columns_map, sorting_columns = self.parse_report_config(
            self.get_report_config(self.REPORT_CONFIG_NAME))

        columns_to_query = ",".join(report_columns_map)
        profile_schema = StructType([StructField(key, StringType(), True) for key in profile_columns_map])
        required_csv_columns = (
            [col(key).alias(label) for key, label in report_columns_map.items()] +
            [col(f"parsedProfile.{key}").alias(label) for key, label in profile_columns_map.items()])

        batch_size = int(self.config.SurveyStatusReportBatchSize)
        report_path = f"{self.config.mlReportPath}/{today}/{self.REPORT_FOLDER}"
        output_dir = f"{self.config.localReportDir}/{report_path}"
        os.makedirs(output_dir, exist_ok=True)

        for solution_id, solution_name in self.get_solutions_to_process():
            self.generate_survey_status_report(
                solution_id, solution_name, columns_to_query, batch_size, output_dir,
                profile_schema, required_csv_columns, sorting_columns)

        logger.info("Zipping the csv content folder and syncing to blob storage")
        utils.zip_and_sync_reports(output_dir, report_path, config=self.config)
        logger.info("Successfully zipped folder and synced to blob storage")


def main():
    """Entry point (replaces the Scala StatusReportJob)."""
    os.environ['PYSPARK_SUBMIT_ARGS'] = (
        '--packages org.mongodb.spark:mongo-spark-connector_2.12:3.0.1 pyspark-shell'
    )

    spark = SparkSession.builder \
        .appName("Survey Status Report") \
        .config("spark.sql.shuffle.partitions", "200") \
        .config("spark.executor.memory", "15g") \
        .config("spark.driver.memory", "100g") \
        .config("spark.executor.memoryFraction", "0.7") \
        .config("spark.storage.memoryFraction", "0.2") \
        .config("spark.storage.unrollFraction", "0.1") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
        .getOrCreate()

    start_time = datetime.now()
    print(f"[START] SurveyStatusReportModel processing started at: {start_time.strftime('%Y-%m-%d %H:%M:%S')}")

    try:
        config = create_config(get_environment_config())
        SurveyStatusReportModel(spark, config).process_data()
        end_time = datetime.now()
        print(f"[END] SurveyStatusReportModel processing completed at: {end_time.strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"[INFO] Total duration: {end_time - start_time}")
    except Exception as e:
        logger.exception("SurveyStatusReportModel processing failed")
        print(f"[ERROR] Processing failed: {e}")
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
import findspark
findspark.init("/opt/spark")

import argparse, json, os, subprocess
from datetime import datetime, timezone, timedelta
from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (StructType, StructField, StringType,
                               IntegerType, BooleanType)

ap = argparse.ArgumentParser()
ap.add_argument("--mode", choices=["test", "prod"], default="test")
args = ap.parse_args()

# ---------------- config ----------------
BROKERS = "10.175.5.159:9092,10.175.5.157:9092,10.175.5.158:9092"
BQ_PROJECT = "prj-kb-prd-looker-gcp-1014"
BQ_DATASET = "kb_prod_dataset"
BUCKET = "kb_prod_avro"
BASE = "/home/analytics/pyspark"
MAX_OFFSETS = 500000
START_OFFSETS = None
IST = timezone(timedelta(hours=5, minutes=30))

CFG = {
    "test": dict(topic="prod.campaign_lead_loadtest", table="campaign_lead_loadtest_raw",
                 checkpoint=f"{BASE}/checkpoints/campaign_lead_loadtest"),
    "prod": dict(topic="prod.special.campaign.nlh.sevabhav26", table="campaign_lead_sevaBhav",
                 checkpoint=f"{BASE}/checkpoints/campaign_lead"),
}[args.mode]

BQ_TABLE = f"{BQ_PROJECT}.{BQ_DATASET}.{CFG['table']}"
OFFSET_LOG = f"{BASE}/logs/campaign_lead_offsets_{args.mode}.log"
OFFSET_GCS = f"gs://{BUCKET}/streaming/offset_logs/campaign_lead_offsets_{args.mode}.log"

# ---------------- spark ----------------
spark = (
    SparkSession.builder.appName(f"campaign_lead_kafka_to_bq_{args.mode}")
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5,"
            "com.google.cloud.spark:spark-bigquery-with-dependencies_2.12:0.36.1")
    .config("spark.sql.session.timeZone", "Asia/Kolkata")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)

# ---------------- read from kafka ----------------
schema = StructType([
    StructField("campaignId", StringType()),
    StructField("name", StringType()),
    StructField("email", StringType()),
    StructField("phone", StringType()),
    StructField("consent", BooleanType()),
    StructField("consentVersion", IntegerType()),
    StructField("source", StringType()),
    StructField("ets", StringType()),
])

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BROKERS)
    .option("subscribe", CFG["topic"])
    #.option("startingOffsets", "earliest")       # first run only; checkpoint takes over after
    .option("startingOffsets", json.dumps({CFG["topic"]: START_OFFSETS}) if START_OFFSETS else "earliest") 
    .option("maxOffsetsPerTrigger", MAX_OFFSETS)
    .option("minPartitions", 6)
    .option("failOnDataLoss", "false")
    .load()
)


def ist_str(ts_col):
    # session timezone is Asia/Kolkata, so this renders IST wall-clock time
    return F.date_format(ts_col, "yyyy-MM-dd HH:mm:ss")


final = (
    raw.select(
        F.from_json(F.col("value").cast("string"), schema).alias("m"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
    )
    .select("m.*", "kafka_partition", "kafka_offset")
    .select(
        F.col("campaignId").alias("campaign_id"),
        F.col("name").alias("full_name"),
        F.col("email"),
        F.col("phone").alias("phone_number"),
        F.col("consent"),
        F.col("consentVersion").cast("long").alias("consent_version"),
        F.col("source"),
        ist_str((F.col("ets").cast("long") / 1000).cast("timestamp")).alias("submitted_at"),
        F.col("kafka_partition").cast("long").alias("kafka_partition"),
        F.col("kafka_offset").cast("long").alias("kafka_offset"),
    )
    .withColumn("pushed_at", ist_str(F.current_timestamp()))
)

# ---------------- helpers ----------------
def run(cmd, timeout=300):
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd[:3])} failed: {(r.stdout + r.stderr)[-500:]}")
    return r.stdout


def get_token():
    return run(["gcloud", "auth", "print-access-token"]).strip()


def write_api(df):
    (df.write.format("bigquery")
        .option("table", BQ_TABLE)
        .option("parentProject", BQ_PROJECT)
        .option("writeMethod", "direct")
        .option("gcpAccessToken", get_token())   # fresh token every batch
        .mode("append")
        .save())


def log_offsets(batch_id, rows, stats):
    rec = {
        "ts": datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S"),
        "batch_id": batch_id, "rows": rows,
        "offsets": {str(r["kafka_partition"]): [r["lo"], r["hi"], r["n"]] for r in stats},
    }
    os.makedirs(os.path.dirname(OFFSET_LOG), exist_ok=True)
    with open(OFFSET_LOG, "a") as f:
        f.write(json.dumps(rec) + "\n")
    try:                                          # second copy in GCS, best effort
        run(["gsutil", "-q", "cp", OFFSET_LOG, OFFSET_GCS])
    except Exception as e:
        print(f"offset log copy to GCS failed (non-fatal): {e}", flush=True)


def push_batch(batch_df, batch_id):
    batch_df = batch_df.persist(StorageLevel.MEMORY_AND_DISK)   # read kafka once per batch
    try:
        stats = (batch_df.groupBy("kafka_partition")
                 .agg(F.min("kafka_offset").alias("lo"),
                      F.max("kafka_offset").alias("hi"),
                      F.count("*").alias("n"))
                 .collect())
        if not stats:
            print(f"batch {batch_id}: empty, nothing to push", flush=True)
            return
        rows = sum(r["n"] for r in stats)

        write_api(batch_df)          # if this fails, the exception stops the run and the batch is retried next time

        log_offsets(batch_id, rows, stats)
        print(f"batch {batch_id}: {rows} rows pushed to {BQ_TABLE}", flush=True)
    finally:
        batch_df.unpersist()


query = (
    final.writeStream
    .foreachBatch(push_batch)
    .option("checkpointLocation", CFG["checkpoint"])
    .trigger(processingTime="1 minute")
    .start()
)
query.awaitTermination()
spark.stop()

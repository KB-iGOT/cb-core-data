"""
Sankalp: 3 Kafka topics -> 3 BigQuery tables and/or 3 CSV files, every 5 minutes.
 
    topic                         BQ table                      CSV file
    prod.sankalp.pledge       ->  sankalp_pledge                sankalp_pledge.csv
    prod.sankalp.event        ->  sankalp_event_enrolment       sankalp_event_enrolment.csv
    prod.sankalp.assessment   ->  sankalp_assessment            sankalp_assessment.csv
 
Two flags pick where the data goes (one or both):
    --bq     append every 5-minute batch to the BigQuery tables   (prod)
    --csv    append every 5-minute batch to local CSV files        (uat)
 
    python3 sankalp_kafka_streams.py --csv          # UAT
    python3 sankalp_kafka_streams.py --bq           # PROD
    KAFKA_BROKERS="host1:9092,host2:9092" python3 sankalp_kafka_streams.py --csv
 
Each topic has its own checkpoint, so a restart continues from where it stopped (no duplicates,
no gaps). Every row also carries kafka_partition, kafka_offset and pushed_at (IST).
"""
import findspark
findspark.init()
 
import argparse, csv, json, os, re, subprocess
from datetime import datetime, timezone, timedelta
from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType
 
ap = argparse.ArgumentParser()
ap.add_argument("--bq", action="store_true", help="write to BigQuery tables")
ap.add_argument("--csv", action="store_true", help="write to CSV files")
args = ap.parse_args()
if not (args.bq or args.csv):
    ap.error("pass --bq and/or --csv")
 
# ---------------- config ----------------
BROKERS = os.environ.get("KAFKA_BROKERS", "10.175.5.159:9092,10.175.5.158:9092,10.175.5.157:9092")
BQ_PROJECT = "prj-kb-prd-looker-gcp-1014"
BQ_DATASET = "kb_prod_dataset"
BUCKET = "kb_prod_avro"
BASE = "/home/analytics/pyspark"
CSV_DIR = f"{BASE}/data/sankalp_csv"
TRIGGER = "5 minutes"
MAX_OFFSETS = 500000                       # per topic per batch
IST = timezone(timedelta(hours=5, minutes=30))
SINK_TAG = "_".join(s for s, on in [("bq", args.bq), ("csv", args.csv)] if on)   # separate checkpoints per sink
 
 
def schema(*fields):
    # everything read as string: values like "score": 85 or "" both arrive safely
    return StructType([StructField(f, StringType()) for f in fields])
 
 
STREAMS = [
    dict(name="sankalp_pledge",
         topic="prod.sankalp.pledge",
         schema=schema("user_id", "context_id", "context_type", "submitted_date", "status")),
    dict(name="sankalp_event_enrolment",
         topic="prod.sankalp.event",
         schema=schema("event_id", "event_type", "user_id", "enrolled_on")),
    dict(name="sankalp_assessment",
         topic="prod.sankalp.assessment",
         schema=schema("user_id", "primary_category", "course_category", "assessment_id",
                       "submitted_on", "score")),
]
 
# ---------------- spark ----------------
packages = ["org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5"]
if args.bq:
    packages.append("com.google.cloud.spark:spark-bigquery-with-dependencies_2.12:0.36.1")
 
spark = (
    SparkSession.builder.appName(f"sankalp_kafka_{SINK_TAG}")
    .config("spark.jars.packages", ",".join(packages))
    .config("spark.sql.session.timeZone", "Asia/Kolkata")
    .config("spark.driver.memory", "3g")
    .getOrCreate()
)
 
 
# ---------------- helpers ----------------
def log(msg):
    print(f"[{datetime.now(IST):%Y-%m-%d %H:%M:%S}] {msg}", flush=True)
 
 
def run(cmd, timeout=300):
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd[:3])} failed: {(r.stdout + r.stderr)[-500:]}")
    return r.stdout
 
 
def get_token():
    return run(["gcloud", "auth", "print-access-token"]).strip()
 
 
def write_bq(df, table):
    (df.write.format("bigquery")
       .option("table", f"{BQ_PROJECT}.{BQ_DATASET}.{table}")
       .option("parentProject", BQ_PROJECT)
       .option("writeMethod", "direct")
       .option("gcpAccessToken", get_token())        # fresh token every batch
       .mode("append")
       .save())
 
 
def write_csv(df, name):
    """Append the batch to one growing CSV per topic (header written once)."""
    os.makedirs(CSV_DIR, exist_ok=True)
    path = f"{CSV_DIR}/{name}.csv"
    new_file = not os.path.exists(path)
    cols = df.columns
    with open(path, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if new_file:
            w.writerow(cols)
        for row in df.toLocalIterator():               # streams rows, no big collect
            w.writerow(["" if row[c] is None else row[c] for c in cols])
 
 
def log_offsets(name, batch_id, rows, stats):
    rec = {"ts": datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S"), "batch_id": batch_id, "rows": rows,
           "offsets": {str(r["kafka_partition"]): [r["lo"], r["hi"], r["n"]] for r in stats}}
    path = f"{BASE}/logs/sankalp/{name}_offsets_{SINK_TAG}.log"
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "a") as f:
        f.write(json.dumps(rec) + "\n")
    if args.bq:                                         # second copy in GCS, best effort
        try:
            run(["gsutil", "-q", "cp", path,
                 f"gs://{BUCKET}/streaming/offset_logs/{os.path.basename(path)}"])
        except Exception as e:
            log(f"{name}: offset log copy to GCS failed (non-fatal): {e}")
 
 
def make_batch_writer(name):
    def push_batch(batch_df, batch_id):
        batch_df = batch_df.persist(StorageLevel.MEMORY_AND_DISK)   # read kafka once per batch
        try:
            stats = (batch_df.groupBy("kafka_partition")
                     .agg(F.min("kafka_offset").alias("lo"), F.max("kafka_offset").alias("hi"),
                          F.count("*").alias("n"))
                     .collect())
            if not stats:
                log(f"{name} batch {batch_id}: empty")
                return
            rows = sum(r["n"] for r in stats)
            # a failure raises -> the stream stops and this batch is retried on the next run
            if args.bq:
                write_bq(batch_df, name)
            if args.csv:
                write_csv(batch_df, name)
            log_offsets(name, batch_id, rows, stats)
            log(f"{name} batch {batch_id}: {rows} rows -> {SINK_TAG}")
        finally:
            batch_df.unpersist()
    return push_batch
 
 
def start_stream(cfg):
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", BROKERS)
           # subscribePattern (exact-match regex) instead of subscribe: a topic that does not exist
           # yet is simply "no partitions" -> no error; it is picked up once it is created.
           # ("subscribe" fails with UnknownTopicOrPartitionException when the topic is missing.)
           .option("subscribePattern", "^" + re.escape(cfg["topic"]) + "$")
           .option("startingOffsets", "earliest")      # first run only; checkpoint takes over after
           .option("maxOffsetsPerTrigger", MAX_OFFSETS)
           .option("failOnDataLoss", "false")
           .load())
 
    fields = [f.name for f in cfg["schema"].fields]
    df = (raw.select(F.from_json(F.col("value").cast("string"), cfg["schema"]).alias("m"),
                     F.col("partition").cast("long").alias("kafka_partition"),
                     F.col("offset").cast("long").alias("kafka_offset"))
             .select(*[F.col(f"m.{c}").alias(c) for c in fields], "kafka_partition", "kafka_offset")
             .withColumn("pushed_at", F.date_format(F.current_timestamp(), "yyyy-MM-dd HH:mm:ss")))
 
    q = (df.writeStream
           .queryName(cfg["name"])
           .foreachBatch(make_batch_writer(cfg["name"]))
           .option("checkpointLocation", f"{BASE}/checkpoints/sankalp/{cfg['name']}_{SINK_TAG}")
           .trigger(processingTime=TRIGGER)
           .start())
    log(f"started {cfg['topic']} -> {cfg['name']} ({SINK_TAG})")
    return q
 
 
def check_topics():
    """Log which topics exist right now. Never fails: a missing topic is only a warning -
    its stream keeps waiting and picks the topic up automatically once it is created."""
    try:
        from confluent_kafka.admin import AdminClient
        existing = set(AdminClient({"bootstrap.servers": BROKERS}).list_topics(timeout=15).topics)
    except Exception as e:
        log(f"could not list topics ({e}); continuing anyway")
        return
    for cfg in STREAMS:
        if cfg["topic"] in existing:
            log(f"topic {cfg['topic']}: found")
        else:
            log(f"topic {cfg['topic']}: NOT FOUND yet - stream stays idle and starts reading once it exists")
 
 
# ---------------- main ----------------
if args.csv:
    os.makedirs(CSV_DIR, exist_ok=True)
log(f"brokers: {BROKERS}")
check_topics()
queries = [start_stream(c) for c in STREAMS]
try:
    spark.streams.awaitAnyTermination()                # returns/raises as soon as ONE stream stops
finally:
    for q in queries:
        if q.isActive:
            q.stop()
    failed = [q.name for q in queries if q.exception()]
    spark.stop()
    if failed:
        raise SystemExit(f"stream(s) failed: {failed}")


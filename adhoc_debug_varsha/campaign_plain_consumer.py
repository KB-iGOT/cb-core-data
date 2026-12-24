# campaign_lead_backup_consumer.py
import json, os, signal, subprocess, time
from datetime import datetime, timezone, timedelta

import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import Consumer, TopicPartition, KafkaError, OFFSET_BEGINNING

# ---------------- config ----------------
BROKERS = "10.175.5.154:9092,10.175.5.155:9092,10.175.5.208:9092"
TOPIC = "prod.campaign_lead"                 # replace with the real topic name
BQ_PROJECT = "prj-kb-prd-looker-gcp-1014"
BQ_DATASET = "kb_prod_dataset"
BQ_TABLE = "campaign_lead_sevaBhav"
BQ_LOCATION = ""                             # dataset location (e.g. asia-south1), see dataset details in BQ console
BUCKET = "kb_prod_avro"
GCS_PREFIX = "backup/campaign_lead_sevaBhav"
KEEP_GCS_FILES = True                        # False = delete the GCS file after a successful load

START_OFFSETS = {}                           # e.g. {0: 22771, 1: 8010, 2: 74219}  (next offset to read)
USE_BQ_OFFSETS = True                        # used only when START_OFFSETS is empty

BATCH_SIZE = 500000                          # flush at this many records ...
MAX_AGE_SEC = 300                            # ... or this many seconds (keeps loads around 288/day)

BASE = "/home/analytics/pyspark"
LOCAL_TMP = f"{BASE}/tmp/campaign_lead_backup"
DEAD_LETTER = f"{BASE}/logs/campaign_lead_backup_dead_letter.jsonl"
IST = timezone(timedelta(hours=5, minutes=30))
TABLE_REF = f"{BQ_PROJECT}:{BQ_DATASET}.{BQ_TABLE}"

SCHEMA = pa.schema([
    ("campaign_id", pa.string()), ("full_name", pa.string()), ("email", pa.string()),
    ("phone_number", pa.string()), ("consent", pa.bool_()), ("consent_version", pa.int64()),
    ("source", pa.string()), ("submitted_at", pa.string()), ("pushed_at", pa.string()),
    ("kafka_partition", pa.int64()), ("kafka_offset", pa.int64()),
])

stopping = False


def log(msg):
    print(f"[{datetime.now(IST):%Y-%m-%d %H:%M:%S}] {msg}", flush=True)


def run(cmd, timeout=900):
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    if r.returncode != 0:
        raise RuntimeError((r.stdout + r.stderr)[-600:])
    return r.stdout


# ---------------- offsets ----------------
def offsets_from_bq():
    sql = (f"SELECT kafka_partition, MAX(kafka_offset) AS mx "
           f"FROM `{BQ_PROJECT}.{BQ_DATASET}.{BQ_TABLE}` GROUP BY kafka_partition")
    out = run(["bq", f"--project_id={BQ_PROJECT}", "--quiet", "query",
               "--use_legacy_sql=false", "--format=json", "--max_rows=1000", sql])
    return {int(r["kafka_partition"]): int(r["mx"]) + 1 for r in json.loads(out or "[]")}


def start_positions(consumer):
    start = dict(START_OFFSETS)
    if not start and USE_BQ_OFFSETS:
        start = offsets_from_bq()
        log(f"offsets from BQ (next to read): {start}")
    md = consumer.list_topics(TOPIC, timeout=15).topics.get(TOPIC)
    if md is None or md.error is not None:
        raise SystemExit(f"topic {TOPIC} not found")
    tps = []
    for p in sorted(md.partitions):
        low, _ = consumer.get_watermark_offsets(TopicPartition(TOPIC, p), timeout=15)
        off = start.get(p)
        if off is None:
            off = OFFSET_BEGINNING
            log(f"partition {p}: no offset known, starting from earliest")
        elif off < low:
            log(f"WARNING partition {p}: wanted {off} but earliest available is {low}; messages were deleted by retention")
            off = low
        tps.append(TopicPartition(TOPIC, p, off))
    return tps


# ---------------- batch -> parquet -> gcs -> bq ----------------
def to_ist(ets):
    try:
        return datetime.fromtimestamp(int(ets) / 1000, IST).strftime("%Y-%m-%d %H:%M:%S")
    except (TypeError, ValueError, OSError, OverflowError):
        return None


def s(x):
    return None if x is None else str(x)


def i(x):
    try:
        return int(x)
    except (TypeError, ValueError):
        return None


def build_table(msgs):
    pushed_at = datetime.now(IST).strftime("%Y-%m-%d %H:%M:%S")
    cols = {f.name: [] for f in SCHEMA}
    bad = []
    for part, off, val in msgs:
        try:
            d = json.loads(val)
            if not isinstance(d, dict):
                raise ValueError("not an object")
        except Exception:
            bad.append((part, off, val))
            continue
        cols["campaign_id"].append(s(d.get("campaignId")))
        cols["full_name"].append(s(d.get("name")))
        cols["email"].append(s(d.get("email")))
        cols["phone_number"].append(s(d.get("phone")))
        cols["consent"].append(d.get("consent") if isinstance(d.get("consent"), bool) else None)
        cols["consent_version"].append(i(d.get("consentVersion")))
        cols["source"].append(s(d.get("source")))
        cols["submitted_at"].append(to_ist(d.get("ets")))
        cols["pushed_at"].append(pushed_at)
        cols["kafka_partition"].append(part)
        cols["kafka_offset"].append(off)
    return pa.table(cols, schema=SCHEMA), bad


def job_ok(job_id):
    cmd = ["bq", f"--project_id={BQ_PROJECT}"]
    if BQ_LOCATION:
        cmd.append(f"--location={BQ_LOCATION}")
    j = json.loads(run(cmd + ["show", "--format=json", "-j", job_id]))
    st = j.get("status", {})
    return st.get("state") == "DONE" and not st.get("errorResult")


def bq_load(uri, job_id):
    """Fixed job id per offset range: BQ refuses to run the same load twice."""
    for attempt in range(5):
        jid = job_id if attempt == 0 else f"{job_id}_r{attempt}"
        try:
            run(["bq", f"--project_id={BQ_PROJECT}", "load", "--source_format=PARQUET",
                 "--noreplace", f"--job_id={jid}", TABLE_REF, uri])
            return
        except RuntimeError as e:
            if "Already Exists" in str(e) and job_ok(jid):
                log(f"load {jid} already completed earlier")
                return
            log(f"bq load attempt {attempt + 1} failed: {e}")
            time.sleep(10 * (attempt + 1))
    raise RuntimeError("bq load failed after 5 attempts")


def flush(batch):
    msgs, ranges = batch["msgs"], batch["ranges"]
    t0 = time.time()
    table, bad = build_table(msgs)
    if bad:
        os.makedirs(os.path.dirname(DEAD_LETTER), exist_ok=True)
        with open(DEAD_LETTER, "a") as f:
            for part, off, val in bad:
                f.write(json.dumps({"partition": part, "offset": off,
                                    "value": (val or b"").decode("utf-8", "replace")}) + "\n")
        log(f"{len(bad)} unparseable messages written to dead letter file")
    if table.num_rows == 0:
        return

    tag = "_".join(f"p{p}_{lo}_{hi}" for p, (lo, hi) in sorted(ranges.items()))
    now = datetime.now(IST)
    name = f"{now:%Y%m%d_%H%M%S}_{tag}.parquet"
    os.makedirs(LOCAL_TMP, exist_ok=True)
    local = f"{LOCAL_TMP}/{name}"
    uri = f"gs://{BUCKET}/{GCS_PREFIX}/dt={now:%Y-%m-%d}/{name}"

    pq.write_table(table, local, compression="snappy")
    try:
        run(["gsutil", "-q", "cp", local, uri])
    finally:
        os.remove(local)
    bq_load(uri, f"bkp_{BQ_TABLE}_{tag}")
    if not KEEP_GCS_FILES:
        run(["gsutil", "-q", "rm", uri])
    log(f"loaded {table.num_rows} rows in {time.time() - t0:.1f}s | offsets {ranges}")


# ---------------- main ----------------
def main():
    global stopping
    signal.signal(signal.SIGINT, lambda *a: globals().update(stopping=True))
    signal.signal(signal.SIGTERM, lambda *a: globals().update(stopping=True))

    consumer = Consumer({
        "bootstrap.servers": BROKERS,
        "group.id": "campaign_lead_backup_manual",     # not used for positions; BQ is the source of truth
        "enable.auto.commit": False,
        "fetch.min.bytes": 1048576,
        "fetch.wait.max.ms": 500,
    })
    consumer.assign(start_positions(consumer))
    log(f"consuming {TOPIC} -> {TABLE_REF}")

    batch, started = {"msgs": [], "ranges": {}}, None
    try:
        while not stopping:
            for m in consumer.consume(num_messages=10000, timeout=1.0):
                if m.error():
                    if m.error().code() != KafkaError._PARTITION_EOF:
                        log(f"kafka error: {m.error()}")
                    continue
                if not batch["msgs"]:
                    started = time.time()
                batch["msgs"].append((m.partition(), m.offset(), m.value()))
                r = batch["ranges"].setdefault(m.partition(), [m.offset(), m.offset()])
                r[1] = m.offset()
            if batch["msgs"] and (len(batch["msgs"]) >= BATCH_SIZE
                                  or time.time() - started >= MAX_AGE_SEC):
                flush(batch)
                batch, started = {"msgs": [], "ranges": {}}, None
    finally:
        if batch["msgs"]:
            log("stopping: flushing last batch")
            flush(batch)
        consumer.close()
        log("stopped")


if __name__ == "__main__":
    main()

"""
One-time backfill of OLD pledges (DB dump CSV) into Kafka topic prod.sankalp.pledge,
WITHOUT duplicating what is already in BigQuery (live events since Kafka went live).

  DB dump column     ->  Kafka event field
  userid             ->  user_id
  contextid          ->  context_id
  contexttype        ->  context_type
  submitteddate      ->  submitted_date   (epoch ms in the dump; see --date-format)
  status             ->  status           (kept as is: SUBMITTED, same as the live events)

Duplicate protection: rows whose (user_id, context_id) is ALREADY in BigQuery are skipped, and
repeated keys inside the dump are sent once. So it is safe to run again: rows sent by an earlier
run are in BigQuery by then and are skipped.

    python3 sankalp_pledge_db_backfill.py --file dump.csv --dry-run      # check only, sends nothing
    python3 sankalp_pledge_db_backfill.py --file dump.csv                # send

Wait ~5 minutes (one stream batch) before a second run, so the first run's rows are in BigQuery.
"""
import argparse
import csv
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone, timedelta

BROKERS = os.environ.get("KAFKA_BROKERS", "10.175.5.157:9092,10.175.5.158:9092,10.175.5.159:9092")
TOPIC = "prod.sankalp.pledge"
BQ_TABLE = "prj-kb-prd-looker-gcp-1014.kb_prod_dataset.sankalp_pledge"
IST = timezone(timedelta(hours=5, minutes=30))

ap = argparse.ArgumentParser()
ap.add_argument("--file", required=True, help="DB dump CSV")
ap.add_argument("--dry-run", action="store_true", help="show what would be sent, send nothing")
ap.add_argument("--date-format", choices=["raw", "ist"], default="raw",
                help="raw = send submitteddate as in the dump (epoch ms); "
                     "ist = convert to 'yyyy-MM-dd HH:mm:ss' IST. Use the SAME format as the live events.")
ap.add_argument("--no-bq-check", action="store_true", help="do not skip keys already in BigQuery (not recommended)")
ap.add_argument("--limit", type=int, default=0, help="send only the first N new rows (0 = all)")
args = ap.parse_args()

csv.field_size_limit(sys.maxsize)          # 'responses' column holds long JSON text


def to_date(v):
    v = (v or "").strip()
    if args.date_format == "raw" or not v:
        return v
    try:
        return datetime.fromtimestamp(int(v) / 1000, IST).strftime("%Y-%m-%d %H:%M:%S")
    except ValueError:
        return v                           # already a date string -> keep as is


def keys_in_bq():
    sql = f"SELECT DISTINCT user_id, context_id FROM `{BQ_TABLE}`"
    out = subprocess.run(["bq", "--quiet", "query", "--use_legacy_sql=false", "--format=csv",
                          "--max_rows=100000000", sql], capture_output=True, text=True)
    if out.returncode != 0:
        msg = (out.stdout + out.stderr)[-500:]
        if "Not found: Table" in msg:
            print("BQ table does not exist yet -> nothing to skip")
            return set()
        sys.exit(f"could not read existing keys from BigQuery:\n{msg}")
    rows = list(csv.reader(out.stdout.splitlines()))[1:]          # drop header
    return {(r[0].strip(), r[1].strip()) for r in rows if len(r) >= 2}


# ---------------- existing keys ----------------
existing = set() if args.no_bq_check else keys_in_bq()
print(f"keys already in BigQuery: {len(existing):,}")

# ---------------- read dump ----------------
events, seen = [], set()
stats = {"rows": 0, "already_in_bq": 0, "dup_in_dump": 0, "missing_ids": 0}
with open(args.file, newline="", encoding="utf-8-sig") as f:
    reader = csv.DictReader(f)
    need = {"userid", "contextid", "contexttype", "submitteddate", "status"}
    missing = need - set(reader.fieldnames or [])
    if missing:
        sys.exit(f"dump is missing column(s): {sorted(missing)}")
    for row in reader:
        stats["rows"] += 1
        key = ((row["userid"] or "").strip(), (row["contextid"] or "").strip())
        if not key[0] or not key[1]:
            stats["missing_ids"] += 1
            continue
        if key in existing:
            stats["already_in_bq"] += 1
            continue
        if key in seen:
            stats["dup_in_dump"] += 1
            continue
        seen.add(key)
        events.append({
            "user_id": key[0],
            "context_id": key[1],
            "context_type": (row["contexttype"] or "").strip(),
            "submitted_date": to_date(row["submitteddate"]),
            "status": (row["status"] or "SUBMITTED").strip(),            # kept as in the dump (live events also send SUBMITTED)
        })
        if args.limit and len(events) >= args.limit:
            break

print(f"dump rows: {stats['rows']:,} | already in BQ (skipped): {stats['already_in_bq']:,} | "
      f"repeated in dump (skipped): {stats['dup_in_dump']:,} | empty ids (skipped): {stats['missing_ids']:,}")
print(f"NEW rows to send: {len(events):,}  ->  {TOPIC} @ {BROKERS}")
for ev in events[:3]:
    print("  sample:", json.dumps(ev))

if args.dry_run:
    print("dry run - nothing sent")
    sys.exit(0)
if not events:
    sys.exit("nothing new to send")

# ---------------- produce ----------------
from confluent_kafka import Producer

producer = Producer({"bootstrap.servers": BROKERS, "acks": "all", "enable.idempotence": True,
                     "linger.ms": 50, "batch.num.messages": 10000})
state = {"ok": 0, "err": 0}


def on_delivery(err, msg):
    if err:
        state["err"] += 1
        if state["err"] <= 10:
            print(f"delivery failed: {err}")
    else:
        state["ok"] += 1


t0 = time.time()
for i, ev in enumerate(events, 1):
    while True:
        try:
            producer.produce(TOPIC, key=ev["user_id"].encode(), value=json.dumps(ev).encode(),
                             on_delivery=on_delivery)
            break
        except BufferError:
            producer.poll(1)
    producer.poll(0)
    if i % 50000 == 0:
        print(f"queued {i:,} / {len(events):,}")

producer.flush(120)
print(f"done in {time.time() - t0:.1f}s | delivered: {state['ok']:,} | failed: {state['err']:,}")
if state["err"] or state["ok"] != len(events):
    sys.exit(1)

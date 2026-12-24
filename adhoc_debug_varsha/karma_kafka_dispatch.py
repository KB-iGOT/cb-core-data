"""
Karma Kafka dispatch -- safe, resumable push of events_df to Kafka
===================================================================

    from karma_kafka_dispatch import dispatch_events, RETRO_SCHEMA

    dispatch_events(
        spark, events_df,
        topic="prod.karma.points.unified.v2.event",
        broker_list=config.kpBrokerList,
        run_path="/home/analytics/pyspark/warehouse/karma_dispatch/retro_2026_10_21",
        schema=RETRO_SCHEMA,
    )

What it does
  1. Turns events_df (event_type, user_id, value=<event JSON>) into the real
     message shape {eventType, data, version, timestamp}  (value is unpacked,
     NOT sent as an escaped string).
  2. WRITES the ready-to-send events to parquet under run_path/events,
     split into num_batches batches. The timestamp is fixed here, so a resend
     carries the SAME timestamp.
  3. Reads the parquet back and sends it batch by batch. A batch is marked done
     (run_path/done) only after every message in it was acknowledged by Kafka.
  4. If anything fails, the job raises. Just call it again with the same
     run_path: the parquet is reused and finished batches are skipped, so only
     the unsent batches go out. (The batch that failed is resent in full, so
     the consumer should ignore a repeated event.)

Safe to run alongside another Spark job / another dispatch:
  - nothing is shared between runs except what is under its own run_path --
    give every job (retro, continuous, ...) a DIFFERENT run_path;
  - concurrent producers are bounded: num_partitions (default 4) at a time;
  - batches are sent one after another, with an optional pause between them.

Test first:  dispatch_events(..., sample_only=1000)
  sends 1000 events, writes no parquet and marks nothing done.
"""

import time

from pyspark.sql import functions as F

# ---- message schemas (edata fields per event family) -----------------------
RETRO_SCHEMA = "eventType string, data struct<edata:struct<userId:string>>, version int"
STREAK_SCHEMA = (
    "eventType string, data struct<edata:struct<userId:string,startDate:string,endDate:string>>, version int"
)
TIME_SPENT_SCHEMA = (
    "eventType string, data struct<edata:struct<userId:string,courseId:string,batchId:string>>, version int"
)


def _producer_conf(broker_list):
    return {
        "bootstrap.servers": broker_list,
        "compression.type": "lz4",
        "linger.ms": 100,
        "batch.size": 1048576,
        "queue.buffering.max.messages": 500000,
        "queue.buffering.max.kbytes": 524288,
        "acks": "all",                 # a message counts as sent only when all in-sync replicas have it
        "enable.idempotence": True,    # no duplicates from producer-side retries
        "message.timeout.ms": 300000,  # give slow brokers 5 min before a message is failed
    }


def _send_batch(spark, batch_df, topic, broker_list):
    """Send one batch. Returns (sent, failed). Never raises for a failed message."""
    sent_acc = spark.sparkContext.accumulator(0)
    failed_acc = spark.sparkContext.accumulator(0)
    conf = _producer_conf(broker_list)

    def send_partition(rows_iter):
        from confluent_kafka import Producer  # must be imported INSIDE the closure

        producer = Producer(conf)
        counts = {"ok": 0, "fail": 0}

        def on_delivery(err, msg):
            if err is not None:
                counts["fail"] += 1
            else:
                counts["ok"] += 1

        n = 0
        for row in rows_iter:
            payload = row.kafka_value.encode("utf-8")
            while True:
                try:
                    producer.produce(topic, value=payload, on_delivery=on_delivery)
                    break
                except BufferError:      # local queue full -> let it drain, then retry
                    producer.poll(1.0)
            n += 1
            if n % 10000 == 0:
                producer.poll(0)         # serve delivery callbacks, non-blocking

        left = producer.flush(600)       # wait for acks; returns messages still unsent
        counts["fail"] += left
        sent_acc.add(counts["ok"])
        failed_acc.add(counts["fail"])

    batch_df.foreachPartition(send_partition)
    return sent_acc.value, failed_acc.value


def dispatch_events(
    spark,
    events_df,
    topic,
    broker_list,
    run_path,
    schema=RETRO_SCHEMA,
    timestamp=None,
    num_batches=24,        # ~1M events per batch for 24M rows; use 1 for small daily runs
    num_partitions=4,      # parallel producers per batch
    pause_seconds=0,       # optional pause between batches to go easy on the consumer
    sample_only=None,      # e.g. 1000 -> test send, nothing persisted / marked done
):
    if not topic or not broker_list:
        raise ValueError("topic and broker_list must both be set")

    events_path = f"{run_path}/events"
    done_path = f"{run_path}/done"

    # ---- test mode ----------------------------------------------------------
    if sample_only:
        ts = timestamp or int(time.time() * 1000)
        sample = (
            events_df.select(F.from_json("value", schema).alias("e")).select("e.*")
            .withColumn("timestamp", F.lit(ts))
            .limit(sample_only)
            .select(F.to_json(F.struct("*"), {"ignoreNullFields": "false"}).alias("kafka_value"))
            .repartition(1)
        )
        sent, failed = _send_batch(spark, sample, topic, broker_list)
        print(f"TEST send: sent={sent} failed={failed}")
        if failed:
            raise RuntimeError(f"test send had {failed} failed messages")
        return

    # ---- 1. persist what we are about to send (once per run_path) ----------
    try:
        spark.read.parquet(events_path).limit(1).count()
        print(f"Reusing events already saved at {events_path}")
    except Exception:
        ts = timestamp or int(time.time() * 1000)
        ready = (
            events_df.select(F.from_json("value", schema).alias("e")).select("e.*")
            .withColumn("timestamp", F.lit(ts))
            # stable split into batches, by user
            .withColumn("batch_id", F.pmod(F.hash("data.edata.userId", "eventType"), F.lit(num_batches)))
        )
        ready.write.mode("overwrite").partitionBy("batch_id").parquet(events_path)
        print(f"Saved events to {events_path}")

    saved = spark.read.parquet(events_path)
    total_rows = saved.count()
    print(f"Events ready to send: {total_rows}")

    # ---- 2. which batches are already done? ---------------------------------
    try:
        done = {r["batch_id"] for r in spark.read.parquet(done_path).select("batch_id").collect()}
    except Exception:
        done = set()
    print(f"Batches already done: {sorted(done)}")

    # ---- 3. send batch by batch ----------------------------------------------
    batch_ids = sorted(r["batch_id"] for r in saved.select("batch_id").distinct().collect())
    for b in batch_ids:
        if b in done:
            continue
        batch_df = (
            saved.filter(F.col("batch_id") == b).drop("batch_id")
            .select(F.to_json(F.struct("*"), {"ignoreNullFields": "false"}).alias("kafka_value"))
            .repartition(num_partitions)
        )
        expected = batch_df.count()
        sent, failed = _send_batch(spark, batch_df, topic, broker_list)
        print(f"batch {b}: expected={expected} acknowledged={sent} failed={failed}")

        if failed or sent != expected:
            raise RuntimeError(
                f"batch {b} not fully acknowledged (expected {expected}, acked {sent}, failed {failed}). "
                f"Fix the problem and call dispatch_events again with the same run_path -- "
                f"finished batches will be skipped."
            )

        spark.createDataFrame([(int(b), expected)], "batch_id int, rows long") \
            .write.mode("append").parquet(done_path)
        if pause_seconds:
            time.sleep(pause_seconds)

    print("All batches dispatched.")

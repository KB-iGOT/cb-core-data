"""
Peer Validation - debug part 2 (read only).

A) Repeat submissions in the OLD ES index (same user + form + course submitted more than once):
   - exact duplicates (same timestamp) vs double-clicks (<1 min) vs real resubmissions (later)
   - did the user change the answers? was the earlier submission REJECTED by a peer?
   - which one did Postgres keep (first / last / other)?
B) Peer-validation forms in Postgres that are NOT in our configured list (e.g. UUID form ids),
   with a few examples and what ES fs-forms-alias-v2 knows about them.

Run next to the weekly report script:   python3 pv_debug_repeats_and_uuid.py
CSVs: /home/analytics/pyspark/reports/peer_validation/debug_<today>/
"""
import findspark
findspark.init()

import os
import sys
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.functions import col

sys.path.append(str(Path(__file__).resolve().parent))
sys.path.append(str(Path(__file__).resolve().parents[2]))
from jobs.default_config import create_config
from jobs.config import get_environment_config
import peerValidationWeeklyReq_v2 as pv          # the weekly report script (change the name if yours differs)

OUT = f"/home/analytics/pyspark/reports/peer_validation/debug_{date.today().isoformat()}"
ES_SUBMISSIONS_INDEX = "fs-forms-data-alias-v2"
BASE_FIELDS = ["formId", "contextId", "submittedBy", "submittedDate"]


def save(df, name):
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{OUT}/{name}")
    print(f"  saved {OUT}/{name}")


def read_es_submissions(rep, form_ids):
    """Try to also get peerReviews / responses / status; fall back to the basic fields if ES refuses."""
    try:
        df = rep.read_es(ES_SUBMISSIONS_INDEX, BASE_FIELDS + ["peerReviews", "responses", "status"])
        df.select("peerReviews", "responses", "status").limit(1).collect()
        extra = True
    except Exception as e:
        print(f"[ES] peerReviews/responses not readable ({str(e)[:150]}); using basic fields only")
        df, extra = rep.read_es(ES_SUBMISSIONS_INDEX, BASE_FIELDS), False
    return df.filter(col("formId").isin(form_ids)), extra


def main():
    os.environ["PYSPARK_SUBMIT_ARGS"] = ("--packages org.elasticsearch:elasticsearch-spark-30_2.12:8.11.0,"
                                         "org.postgresql:postgresql:42.6.0 pyspark-shell")
    spark = (SparkSession.builder.appName("PV debug repeats + uuid")
             .config("spark.driver.memory", "20g").config("spark.sql.shuffle.partitions", "50").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    config = create_config(get_environment_config())
    rep = pv.PeerValidationReport(spark, config)
    os.makedirs(OUT, exist_ok=True)

    all_forms = (rep.read_es("fs-forms-alias-v2", ["formId", "contextType", "status", "createdDate", "additionalProperties"])
                 .select(col("formId").alias("form_id"), col("contextType").alias("es_context_type"),
                         col("status").alias("es_form_status"),
                         F.from_unixtime(col("createdDate") / 1000).alias("es_form_created"),
                         col("additionalProperties.identifier").alias("es_course_id")).cache())
    form_ids = [r.form_id for r in all_forms.filter(col("es_course_id").isin(pv.COURSE_IDS))
                .select("form_id").distinct().collect()]
    print(f"configured peer-validation forms: {len(form_ids)}")

    # =============================== A) repeats in ES ===============================
    es, extra = read_es_submissions(rep, form_ids)
    key = ["form_id", "course_id", "user_id"]
    es = es.select(col("formId").alias("form_id"), col("contextId").alias("course_id"),
                   col("submittedBy").alias("user_id"), col("submittedDate").cast("long").alias("ts"),
                   *( [F.to_json("responses").alias("answers"),
                       F.expr("exists(peerReviews, x -> x.status = 'REJECTED')").alias("rejected"),
                       F.expr("exists(peerReviews, x -> x.status = 'APPROVED')").alias("approved"),
                       F.size("peerReviews").alias("peers"),
                       col("status").alias("sub_status")] if extra else []))

    w = Window.partitionBy(*key).orderBy("ts")
    es = (es.withColumn("n_subs", F.count("*").over(Window.partitionBy(*key)))
            .withColumn("attempt", F.row_number().over(w))
            .withColumn("prev_ts", F.lag("ts").over(w))
            .withColumn("gap_sec", (col("ts") - col("prev_ts")) / 1000)
            .withColumn("submitted_at", F.from_unixtime(col("ts") / 1000)))
    if extra:
        es = (es.withColumn("same_answers_as_prev", col("answers") == F.lag("answers").over(w))
                .withColumn("prev_rejected", F.lag("rejected").over(w))
                .withColumn("prev_approved", F.lag("approved").over(w)))
    es = es.cache()

    repeats = es.filter(col("attempt") > 1).withColumn(
        "kind", F.when(col("gap_sec") == 0, "1. exact duplicate (same millisecond)")
                 .when(col("gap_sec") <= 60, "2. within 1 minute (double click / retry)")
                 .when(col("gap_sec") <= 86400, "3. same day, later")
                 .otherwise("4. a later day"))

    print("\n================ A) REPEAT SUBMISSIONS IN ES ================")
    print(f"ES submissions: {es.count():,} | users+form+course: {es.select(*key).distinct().count():,} | "
          f"extra (repeat) submissions: {repeats.count():,}")
    print("how many times the same user submitted the same form:")
    es.filter(col("attempt") == 1).groupBy("n_subs").count().orderBy("n_subs").show(truncate=False)
    print("repeat submissions by gap from the previous one:")
    repeats.groupBy("kind").count().orderBy("kind").show(truncate=False)
    if extra:
        print("repeat submissions: answers changed? previous one rejected / approved by a peer?")
        (repeats.groupBy("kind", "same_answers_as_prev", "prev_rejected", "prev_approved").count()
         .orderBy("kind", F.desc("count")).show(40, truncate=False))
    print("repeat submissions by month and course (top 20):")
    (repeats.groupBy(F.date_format("submitted_at", "yyyy-MM").alias("month"), "course_id").count()
     .orderBy(F.desc("count")).show(20, truncate=False))

    # which one did Postgres keep?
    pg = (rep.read_form_submissions(form_ids)
          .select(col("formId").alias("form_id"), col("contextId").alias("course_id"),
                  col("submittedBy").alias("user_id"), col("submittedDate").alias("pg_ts")))
    kept = (es.filter(col("n_subs") > 1).groupBy(*key)
            .agg(F.min("ts").alias("first_ts"), F.max("ts").alias("last_ts"))
            .join(pg, key, "left")
            .withColumn("pg_kept", F.when(col("pg_ts") == col("last_ts"), "latest")
                                    .when(col("pg_ts") == col("first_ts"), "first")
                                    .when(col("pg_ts").isNull(), "missing")
                                    .otherwise("a middle one")))
    print("for users with repeats, which submission does Postgres hold?")
    kept.groupBy("pg_kept").count().show(truncate=False)

    # examples: 30 users with repeats, all their submissions side by side
    sample_keys = es.filter(col("n_subs") > 1).select(*key).distinct().limit(30)
    example_cols = key + ["attempt", "n_subs", "submitted_at", "gap_sec"] + \
        (["same_answers_as_prev", "prev_rejected", "peers", "rejected", "approved", "sub_status"] if extra else [])
    save(es.join(sample_keys, key, "left_semi").select(*example_cols).orderBy(*key, "attempt"),
         "repeat_examples")
    save(repeats.select(*[c for c in example_cols + ["kind"]]), "all_repeat_submissions")

    # =============================== B) unknown / UUID forms ===============================
    print("\n================ B) PEER-VALIDATION FORMS IN POSTGRES NOT IN OUR LIST ================")
    pg_forms = (spark.read.format("jdbc")
                .option("url", f"jdbc:postgresql://{config.appPostgresHost}/form")
                .option("query", """SELECT formid, contextid, count(*) AS submissions,
                                           to_timestamp(min(submitteddate)/1000) AS first_submitted,
                                           to_timestamp(max(submitteddate)/1000) AS last_submitted
                                    FROM form_submissions WHERE contexttype = 'peerValidationSurvey'
                                    GROUP BY formid, contextid""")
                .option("user", config.appPostgresUsername).option("password", config.appPostgresCredential)
                .option("driver", "org.postgresql.Driver").load()
                .withColumn("id_format", F.when(col("formid").rlike("^[0-9]+$"), "numeric")
                            .when(col("formid").rlike("^[0-9a-fA-F-]{36}$"), "uuid").otherwise("other"))
                .withColumn("in_report_list", col("formid").isin(form_ids))
                .withColumn("course_in_report_list", col("contextid").isin(pv.COURSE_IDS)))
    pg_forms = pg_forms.join(all_forms, pg_forms.formid == all_forms.form_id, "left").drop("form_id").cache()
    print("peer-validation forms in Postgres by id format / in our list:")
    (pg_forms.groupBy("id_format", "in_report_list", "course_in_report_list")
     .agg(F.count("*").alias("forms"), F.sum("submissions").alias("submissions"),
          F.min("first_submitted").alias("first"), F.max("last_submitted").alias("last")).show(truncate=False))
    print("forms NOT in our list (examples):")
    unknown = pg_forms.filter(~col("in_report_list")).orderBy(F.desc("last_submitted"))
    unknown.select("formid", "contextid", "submissions", "first_submitted", "last_submitted",
                   "es_context_type", "es_form_status", "es_form_created", "es_course_id").show(20, truncate=False)
    save(unknown, "unknown_pv_forms")

    print("are any configured COURSES now on a UUID form? (forms per course, numeric vs uuid)")
    (pg_forms.filter(col("course_in_report_list")).groupBy("contextid")
     .agg(F.collect_set("id_format").alias("formats"), F.count("*").alias("forms"))
     .filter(F.size("formats") > 1).show(20, truncate=False))
    spark.stop()


if __name__ == "__main__":
    main()

"""
Peer Validation - debug: old ES submissions vs Postgres form_submissions.

Answers:
  Issue 1 (cumulative dropped 56,021 -> 46,196):
     - how many ES submissions collapse into one Postgres row (same user + form + course)?
     - which ES submissions are missing from Postgres altogether (by month)?
  Issue 2 (zero since 9 Nov):
     - what Postgres has for the peer-validation forms since 1 Nov (submitteddate AND updateddate),
       and whether submitteddate looks like ms / seconds / null for the new rows.

Read only. Put it next to the weekly report script and run:
    python3 pv_debug_es_vs_pg.py
Output: printed tables + CSVs in /home/analytics/pyspark/reports/peer_validation/debug_<today>/
"""
import findspark
findspark.init()

import os
import sys
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col

sys.path.append(str(Path(__file__).resolve().parent))
sys.path.append(str(Path(__file__).resolve().parents[2]))
from jobs.default_config import create_config
from jobs.config import get_environment_config
from dfutil.utils import utils
import peerValidationWeeklyReq_v2 as pv          # the weekly report script (change the name if yours differs)

OUT = f"/home/analytics/pyspark/reports/peer_validation/debug_{date.today().isoformat()}"
ES_SUBMISSIONS_INDEX = "fs-forms-data-alias-v2"      # old index the report used before 06 Nov


def save(df, name):
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{OUT}/{name}")


def main():
    os.environ["PYSPARK_SUBMIT_ARGS"] = ("--packages org.elasticsearch:elasticsearch-spark-30_2.12:8.11.0,"
                                         "org.postgresql:postgresql:42.6.0 pyspark-shell")
    spark = (SparkSession.builder.appName("PV debug ES vs PG")
             .config("spark.driver.memory", "20g").config("spark.sql.shuffle.partitions", "50").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    config = create_config(get_environment_config())
    rep = pv.PeerValidationReport(spark, config)

    # ---- the configured peer-validation forms (same as the report)
    forms = (rep.read_es("fs-forms-alias-v2", ["formId", "additionalProperties"])
             .select(col("formId").alias("form_id"), col("additionalProperties.identifier").alias("course_id"))
             .filter(col("course_id").isin(pv.COURSE_IDS)).distinct())
    form_ids = [r.form_id for r in forms.collect()]
    print(f"\nforms for configured courses: {len(form_ids)}")

    to_day = lambda c: F.to_date(F.from_unixtime(col(c) / 1000))

    # ---- ES (old) submissions
    es = (rep.read_es(ES_SUBMISSIONS_INDEX, ["formId", "contextId", "submittedBy", "submittedDate"])
          .filter(col("formId").isin(form_ids))
          .select(col("formId").alias("form_id"), col("contextId").alias("course_id"),
                  col("submittedBy").alias("user_id"), col("submittedDate").cast("long").alias("es_ts"))
          .withColumn("es_day", to_day("es_ts")).cache())

    # ---- Postgres submissions (no date filter, every row for these forms)
    pg = (rep.read_form_submissions(form_ids)
          .select(col("formId").alias("form_id"), col("contextId").alias("course_id"),
                  col("submittedBy").alias("user_id"), col("submittedDate").alias("pg_ts"))
          .withColumn("pg_day", to_day("pg_ts")).cache())
    # updateddate is not returned by the report's read, so fetch it separately (same forms)
    ids = ", ".join("'" + f.replace("'", "''") + "'" for f in form_ids)
    pg_upd = (spark.read.format("jdbc")
              .option("url", f"jdbc:postgresql://{config.appPostgresHost}/form")
              .option("query", f"""SELECT formid, contexttype, userid, submittedby, submitteddate, updateddate, status
                                    FROM form_submissions WHERE formid IN ({ids})""")
              .option("user", config.appPostgresUsername).option("password", config.appPostgresCredential)
              .option("driver", "org.postgresql.Driver").option("fetchsize", 10000).load().cache())

    key = ["form_id", "course_id", "user_id"]
    print("\n================ ISSUE 1: totals ================")
    es_total, es_keys = es.count(), es.select(*key).distinct().count()
    pg_total, pg_keys = pg.count(), pg.select(*key).distinct().count()
    print(f"ES  submissions: {es_total:,} | distinct (user, form, course): {es_keys:,}")
    print(f"PG  submissions: {pg_total:,} | distinct (user, form, course): {pg_keys:,}")
    print(f"ES submissions that are a repeat of the same (user, form, course): {es_total - es_keys:,}")
    print(f"PG rows by contexttype (all rows for these forms):")
    pg_upd.groupBy("contexttype").count().show(truncate=False)

    missing = es.select(*key).distinct().join(pg.select(*key).distinct(), key, "left_anti")
    extra = pg.select(*key).distinct().join(es.select(*key).distinct(), key, "left_anti")
    print(f"(user, form, course) in ES but NOT in PG: {missing.count():,}")
    print(f"(user, form, course) in PG but NOT in ES: {extra.count():,}")

    print("ES vs PG submissions by month (ES = all docs, PG = rows by submitteddate):")
    by_month = (es.groupBy(F.date_format("es_day", "yyyy-MM").alias("month")).agg(F.count("*").alias("es_docs"),
                F.countDistinct(*key).alias("es_distinct_keys"))
                .join(pg.groupBy(F.date_format("pg_day", "yyyy-MM").alias("month")).agg(F.count("*").alias("pg_rows")),
                      "month", "outer").orderBy("month"))
    by_month.show(50, truncate=False)

    print("ES keys missing in PG, by ES submission month:")
    (es.join(missing, key, "left_semi").groupBy(F.date_format("es_day", "yyyy-MM").alias("month"))
     .agg(F.countDistinct(*key).alias("missing_keys")).orderBy("month").show(50, truncate=False))

    print("================ ISSUE 2: what PG has since 1 Nov ================")
    print("latest submitteddate / updateddate for these forms:")
    pg_upd.agg(F.from_unixtime(F.max("submitteddate") / 1000).alias("max_submitted"),
               F.from_unixtime(F.max("updateddate") / 1000).alias("max_updated")).show(truncate=False)
    print("submitteddate format check (digits: 13 = ms, 10 = seconds, null):")
    (pg_upd.groupBy(F.length(col("submitteddate").cast("string")).alias("digits"),
                    F.length(col("updateddate").cast("string")).alias("upd_digits")).count()
     .orderBy("digits").show(truncate=False))
    print("rows per day since 1 Nov, by submitteddate and by updateddate:")
    nov1 = 1793471400000   # 2026-11-01 00:00 IST
    sub_day = (pg_upd.filter(col("submitteddate") >= nov1).groupBy(to_day("submitteddate").alias("day"))
               .agg(F.count("*").alias("by_submitteddate")))
    upd_day = (pg_upd.filter(col("updateddate") >= nov1).groupBy(to_day("updateddate").alias("day"))
               .agg(F.count("*").alias("by_updateddate")))
    sub_day.join(upd_day, "day", "outer").orderBy("day").show(60, truncate=False)
    print("ES docs per day since 1 Nov (old index - does it still get anything?):")
    es.filter(col("es_ts") >= nov1).groupBy("es_day").count().orderBy("es_day").show(60, truncate=False)

    os.makedirs(OUT, exist_ok=True)
    save(by_month, "by_month")
    save(es.join(missing, key, "left_semi"), "es_missing_in_pg")
    save(pg_upd.filter((col("submitteddate") >= nov1) | (col("updateddate") >= nov1)), "pg_rows_since_nov1")
    print(f"\nCSVs written under {OUT}")
    spark.stop()


if __name__ == "__main__":
    main()

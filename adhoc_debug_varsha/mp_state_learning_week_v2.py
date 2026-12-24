import findspark

findspark.init()

import argparse
import os
import shutil
import sys
import time
from datetime import date, datetime
from pathlib import Path

import duckdb
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

sys.path.append(str(Path(__file__).resolve().parents[2]))
from constants.ParquetFileConstants import ParquetFileConstants
from dfutil.utils import utils
from jobs.config import get_environment_config
from jobs.default_config import create_config

# ------------------------------------------------------------------ settings
MP_STATE_NAME = "MADHYA PRADESH"           # matched against org hierarchy mdo_name (case-insensitive)
WEEK_START = "2026-12-07 00:00:00"
WEEK_END = "2026-12-15 23:59:59"
RUN_FROM = date(2026, 12, 7)               # outside these dates the job does nothing (unless --dry-run)
RUN_UNTIL = date(2026, 12, 15)             # 12 Dec run picks up the last points / completions of 11 Dec

TOP_LEARNERS_TABLE = "slw_mdo_top_learners"
TOP_LEARNERS_STAGE = "slw_mdo_top_learners_mp_week_stage"
USER_LEADERBOARD_TABLE = "nlw_user_leaderboard"
SLW_MDO_TABLE = "slw_mdo_leaderboard"                   # Postgres: MP orgs under parent_id = MP
SLW_MDO_STAGE = "slw_mdo_leaderboard_mp_week_stage"
SLW_MDO_COLS = "parent_id, size, row_num, org_id, org_name, total_learning_hours, total_users"
# what goes into slw_mdo_leaderboard.total_learning_hours and decides its row_num (within size):
#   "hours"      = week learning hours (rounded)
#   "per_capita" = week karma points per user              <- in use
#   "points"     = week total karma points
SLW_MDO_METRIC = "per_capita"


# ------------------------------------------------------------------ helpers
def duration_to_hours(c):
    parts = F.split(F.col(c), ":")
    return F.when(F.col(c).rlike(r"^\d{1,2}:\d{2}:\d{2}$"),
                  parts.getItem(0).cast("double") + parts.getItem(1).cast("double") / 60.0
                  + parts.getItem(2).cast("double") / 3600.0).otherwise(F.lit(0.0))


def parse_bucket_string(bucket_str):
    buckets = []
    for seg in bucket_str.split(","):
        seg = seg.strip()
        if seg.lower().startswith("above"):
            min_val, size = seg[len("above"):].strip().rsplit("-", 1)
            buckets.append({"size": size.strip().upper(), "min": int(min_val.strip()), "max": None})
        else:
            rng, size = seg.rsplit("-", 1)
            lo, hi = rng.strip().split("-")
            buckets.append({"size": size.strip().upper(), "min": int(lo), "max": int(hi)})
    return buckets


def build_bucket_expr(bucket_config):
    expr = None
    for b in sorted(bucket_config, key=lambda x: x["min"], reverse=True):
        cond = (F.col("user_count") >= b["min"]) if b["max"] is None else \
               ((F.col("user_count") >= b["min"]) & (F.col("user_count") <= b["max"]))
        expr = F.when(cond, F.lit(b["size"])) if expr is None else expr.when(cond, F.lit(b["size"]))
    return expr.otherwise(F.lit("XS"))


def per_capita(df):
    return df.withColumn("per_capita_kp", F.when(F.col("user_count") > 0,
                         F.round(F.col("total_points").cast("double") / F.col("user_count").cast("double"), 4))
                         .otherwise(F.lit(0.0)))


def pg_connect(config):
    import psycopg2
    host, _, port = config.appPostgresHost.partition(":")
    return psycopg2.connect(host=host, port=int(port or 5432), dbname=config.appPostgresSchema,
                            user=config.appPostgresUsername, password=config.appPostgresCredential)


def jdbc_write(df, config, table, mode, truncate=False):
    w = (df.write.format("jdbc")
         .option("url", f"jdbc:postgresql://{config.appPostgresHost}/{config.appPostgresSchema}")
         .option("dbtable", table)
         .option("user", config.appPostgresUsername).option("password", config.appPostgresCredential)
         .option("driver", "org.postgresql.Driver"))
    if truncate:
        w = w.option("truncate", "true")
    w.mode(mode).save()


def pg_replace_rows(df, config, table, stage, key_col, key_values, cols):
    """Write df to a stage table, then in ONE transaction delete rows whose key_col is in key_values
    and insert the stage rows. All other rows stay as they are."""
    jdbc_write(df.select(*[c.strip() for c in cols.split(",")]), config, stage, "overwrite")
    conn = pg_connect(config)
    try:
        with conn, conn.cursor() as cur:
            cur.execute(f"DELETE FROM {table} WHERE {key_col} = ANY(%s)", (list(key_values),))
            deleted = cur.rowcount
            cur.execute(f"INSERT INTO {table} ({cols}) SELECT {cols} FROM {stage}")
            inserted = cur.rowcount
        with conn, conn.cursor() as cur:
            cur.execute(f"DROP TABLE IF EXISTS {stage}")
    finally:
        conn.close()
    print(f"{table}: MP rows replaced (deleted {deleted:,}, inserted {inserted:,})", flush=True)


# ------------------------------------------------------------------ shared inputs (week window)
class WeekData:
    def __init__(self, spark, config):
        self.spark, self.config = spark, config
        w = lambda c: (F.col(c) >= F.lit(WEEK_START)) & (F.col(c) <= F.lit(WEEK_END))

        self.org = (spark.read.parquet(f"{config.warehouseReportDir}/{config.dwOrgTable}")
                    .select("mdo_id", "mdo_name", "ministry_id", "department_id")
                    .dropDuplicates(["mdo_id"]).cache())

        mp = self.org.filter(F.upper(F.trim("mdo_name")) == MP_STATE_NAME.upper()).collect()
        if len(mp) != 1:
            sys.exit(f"Expected exactly 1 org named '{MP_STATE_NAME}', found {len(mp)}: "
                     f"{[(r.mdo_id, r.mdo_name) for r in mp]}")
        self.mp_id, self.mp_name = mp[0].mdo_id, mp[0].mdo_name
        self.mp_children = sorted(r.mdo_id for r in self.org.filter(F.col("ministry_id") == self.mp_id)
                                  .select("mdo_id").distinct().collect() if r.mdo_id != self.mp_id)
        self.mp_ids = [self.mp_id] + self.mp_children
        print(f"MP state: {self.mp_name} ({self.mp_id}) | child orgs: {len(self.mp_children):,}", flush=True)

        self.users = (spark.read.parquet(ParquetFileConstants.USER_ORG_COMPUTED_FILE)
                      .withColumnRenamed("userID", "user_id").withColumnRenamed("userOrgID", "mdo_id")
                      .select("user_id", "mdo_id", "fullName", "designation", "userProfileImgUrl")
                      .dropDuplicates(["user_id"]).cache())

        self.karma = (spark.read.parquet(ParquetFileConstants.USER_KARMA_POINTS_PARQUET_FILE)
                      .filter(w("credit_date"))
                      .groupBy(F.col("userid").alias("user_id"))
                      .agg(F.sum("points").alias("user_total_points"),
                           F.max("credit_date").alias("last_credit_date")).cache())

        content_enrol = (spark.read.parquet(ParquetFileConstants.ENROLMENT_WAREHOUSE_COMPUTED_PARQUET_FILE)
                         .withColumnRenamed("userID", "user_id").withColumnRenamed("certificateID", "certificate_id")
                         .filter(w("first_completed_on") & F.col("certificate_id").isNotNull()))
        content_master = (spark.read.parquet(ParquetFileConstants.CONTENT_WAREHOUSE_COMPUTED_PARQUET_FILE)
                          .filter(F.col("content_sub_type").isin("Course", "Moderated Course", "External Content"))
                          .select("content_id", "content_duration"))
        event_enrol = (spark.read.parquet(f"{config.baseCachePath}/eventEnrolmentDetails")
                       .filter(w("completed_on_datetime") & F.col("certificate_id").isNotNull()))
        event_master = (spark.read.parquet(ParquetFileConstants.EVENT_PARQUET_FILE)
                        .withColumnRenamed("duration", "event_complete_duration")
                        .select("event_id", "event_complete_duration"))

        content_done = content_enrol.join(content_master, "content_id")
        self.certificates = (content_done.select("user_id", "certificate_id")
                             .unionByName(event_enrol.select("user_id", "certificate_id"))
                             .groupBy("user_id").agg(F.countDistinct("certificate_id").alias("total_certificates")))

        content_hours = (content_done.withColumn("h", duration_to_hours("content_duration"))
                         .groupBy("user_id").agg(F.sum(F.coalesce("h", F.lit(0.0))).alias("content_learning_hours")))
        event_hours = (event_enrol.join(event_master, "event_id", "left")
                       .withColumn("h", duration_to_hours("event_complete_duration"))
                       .groupBy("user_id").agg(F.sum(F.coalesce("h", F.lit(0.0))).alias("event_learning_hours")))
        self.hours = (content_hours.join(event_hours, "user_id", "full_outer")
                      .select("user_id", F.round(F.coalesce("content_learning_hours", F.lit(0.0))
                                                 + F.coalesce("event_learning_hours", F.lit(0.0)), 2)
                              .alias("total_learning_hours")).cache())

        self.badges = (spark.read.parquet(ParquetFileConstants.GAMIFICATION_BADGE_USER_ENROLMENT_PARQUET_FILE)
                       .withColumnRenamed("userID", "user_id")
                       .filter(w("badge_issued_on") & F.col("enrolment_badge_id").isNotNull())
                       .groupBy("user_id").agg(F.count("enrolment_badge_id").alias("total_badges")))


# ------------------------------------------------------------------ 2. user leaderboard (ALL users)
def user_leaderboard(d, config, dry_run):
    print("\n=== User leaderboard (all users, week) ===", flush=True)
    w = Window.partitionBy("org_id").orderBy(F.desc("total_points"), F.asc("last_credit_date"))
    df = (d.users
          .join(d.karma, "user_id", "left").join(d.hours, "user_id", "left")
          .join(d.certificates, "user_id", "left").join(d.badges, "user_id", "left")
          .select(F.col("user_id").alias("userid"), F.col("mdo_id").alias("org_id"),
                  F.col("fullName").alias("fullname"), "designation",
                  F.col("userProfileImgUrl").alias("profile_image"),
                  F.coalesce("user_total_points", F.lit(0)).alias("total_points"),
                  F.coalesce("total_learning_hours", F.lit(0.0)).alias("total_learning_hours"),
                  F.coalesce("total_certificates", F.lit(0)).alias("count"),
                  F.coalesce("total_badges", F.lit(0)).alias("total_badges"),
                  "last_credit_date",
                  F.lit(None).cast("integer").alias("row_num"))
          .withColumn("rank", F.dense_rank().over(w))
          .cache())
    print(f"users: {df.count():,} | with week points: {df.filter('total_points > 0').count():,}", flush=True)
    df.orderBy(F.desc("total_points")).show(10, truncate=False)
    if dry_run:
        print("dry run - Postgres not written", flush=True)
        return
    jdbc_write(df, config, USER_LEADERBOARD_TABLE, "overwrite", truncate=True)    # same as NLW job
    print(f"{USER_LEADERBOARD_TABLE}: rewritten with week data for all users", flush=True)


# ------------------------------------------------------------------ 3. MDO leaderboard (MP only) -> Postgres slw_mdo_leaderboard
def mdo_leaderboard(d, spark, config, dry_run):
    print("\n=== MDO leaderboard (MP only, week) ===", flush=True)
    stats = lambda users: (users.join(d.karma, "user_id", "left").join(d.hours, "user_id", "left"))

    # one row per MP child org, ranked within its size bucket (MP orgs only)
    org_rows = (stats(d.users.filter(F.col("mdo_id").isin(d.mp_children)).select("user_id", "mdo_id"))
                .groupBy("mdo_id")
                .agg(F.countDistinct("user_id").alias("user_count"),
                     F.coalesce(F.sum("user_total_points"), F.lit(0).cast("long")).alias("total_points"),
                     F.coalesce(F.round(F.sum("total_learning_hours"), 2), F.lit(0.0)).alias("total_learning_hours"))
                .join(d.org.select("mdo_id", F.col("mdo_name").alias("org_name")), "mdo_id", "left")
                .withColumn("org_name", F.coalesce("org_name", "mdo_id"))
                .withColumnRenamed("mdo_id", "org_id"))
    org_rows = per_capita(org_rows) \
        .withColumn("size", build_bucket_expr(parse_bucket_string(config.sizeBucketString)))

    # ---- Postgres slw_mdo_leaderboard: MP orgs only, parent_id = MP, ranked within size
    metric = {"hours": F.round("total_learning_hours"),
              "per_capita": F.col("per_capita_kp"),
              "points": F.col("total_points")}[SLW_MDO_METRIC]
    slw = (org_rows.withColumn("metric", metric)
           .withColumn("row_num", F.row_number().over(
               Window.partitionBy("size").orderBy(F.desc("metric"), F.desc("total_points"), "org_id")))
           .select(F.lit(d.mp_id).alias("parent_id"), "size", F.col("row_num").cast("int"), "org_id", "org_name",
                   F.col("metric").cast("int").alias("total_learning_hours"),
                   F.col("user_count").cast("int").alias("total_users"))
           .cache())
    print(f"Postgres {SLW_MDO_TABLE}: {slw.count():,} MP org rows (total_learning_hours = {SLW_MDO_METRIC})", flush=True)
    slw.orderBy("size", "row_num").show(15, truncate=False)

    if dry_run:
        print(f"dry run - Postgres {SLW_MDO_TABLE} not written", flush=True)
        return

    # Postgres: replace only parent_id = MP, in one transaction
    pg_replace_rows(slw, config, SLW_MDO_TABLE, SLW_MDO_STAGE, "parent_id", [d.mp_id], SLW_MDO_COLS)


# ------------------------------------------------------------------ 1. top 10 learners (MP only)
def top_learners(d, spark, config, dry_run):
    print("\n=== Top learners (MP only, week) ===", flush=True)
    project_dir = str(Path(__file__).resolve().parents[3])
    temp_dir = f"{project_dir}/temp_mp_week_top_learners"
    shutil.rmtree(temp_dir, ignore_errors=True)
    os.makedirs(temp_dir, exist_ok=True)
    try:
        con = duckdb.connect(database=f"{temp_dir}/lb.duckdb")
        con.execute(f"SET temp_directory='{temp_dir}'")
        con.execute("SET memory_limit='8GB'")
        ids_sql = ", ".join(f"'{i}'" for i in d.mp_ids)
        con.execute(f"""CREATE VIEW user_org AS SELECT * FROM read_parquet('{ParquetFileConstants.USER_ORG_COMPUTED_FILE}/**.parquet')
                        WHERE userOrgID IN ({ids_sql})""")
        con.execute(f"CREATE VIEW org_hierarchy AS SELECT * FROM read_parquet('{ParquetFileConstants.ORG_COMPLETE_HIERARCHY_PARQUET_FILE}')")
        con.execute(f"""CREATE TABLE karma_aggregated AS
                        SELECT userid, SUM(points) AS total_points, MAX(credit_date) AS last_credit_date
                        FROM read_parquet('{ParquetFileConstants.USER_KARMA_POINTS_PARQUET_FILE}')
                        WHERE credit_date >= '{WEEK_START}' AND credit_date <= '{WEEK_END}' GROUP BY userid""")
        # ---- same hierarchy logic as MinistryLeaderBoardModel ----
        con.execute("CREATE TABLE distinct_mdos AS SELECT DISTINCT userOrgID FROM user_org")
        con.execute("CREATE TABLE joined_orgs AS SELECT oh.* FROM org_hierarchy oh JOIN distinct_mdos dm ON oh.sborgid = dm.userOrgID")
        cols = """uo.userID, {p} AS userParentID, uo.professionalDetails.designation AS designation,
                  uo.userProfileImgUrl, uo.fullName, uo.userOrgName"""
        con.execute(f"""CREATE TABLE orgs_l3 AS SELECT DISTINCT {cols.format(p='uo.userOrgID')} FROM user_org uo
                        JOIN (SELECT DISTINCT sborgid AS organisationID FROM joined_orgs
                              WHERE sborgtype = 'mdo' AND sborgsubtype != 'department') o ON uo.userOrgID = o.organisationID""")
        con.execute(f"""CREATE TABLE orgs_l2 AS SELECT DISTINCT {cols.format(p='dept.departmentID')} FROM user_org uo
                        JOIN (SELECT DISTINCT jo1.sborgid AS departmentID, jo2.sborgid AS organisationID
                              FROM joined_orgs jo1 LEFT JOIN joined_orgs jo2 ON jo1.mapid = jo2.l2mapid
                              WHERE jo1.sborgtype = 'department') dept
                          ON uo.userOrgID = dept.departmentID OR uo.userOrgID = dept.organisationID""")
        con.execute(f"""CREATE TABLE orgs_l1 AS SELECT DISTINCT {cols.format(p='m.ministryID')} FROM user_org uo
                        JOIN (SELECT DISTINCT jo1.sborgid AS ministryID, jo2.sborgid AS departmentID, jo3.sborgid AS organisationID
                              FROM joined_orgs jo1 LEFT JOIN joined_orgs jo2 ON jo1.mapid = jo2.l1mapid
                              LEFT JOIN joined_orgs jo3 ON jo2.mapid = jo3.l2mapid
                              WHERE jo1.sborgtype IN ('ministry', 'state')) m
                          ON uo.userOrgID = m.ministryID OR uo.userOrgID = m.departmentID OR uo.userOrgID = m.organisationID""")
        con.execute("CREATE TABLE uoc AS SELECT * FROM orgs_l3 UNION ALL SELECT * FROM orgs_l2 UNION ALL SELECT * FROM orgs_l1")
        con.execute("""CREATE TABLE leaderboard_final AS
                       SELECT uoc.userID AS userid, uoc.userParentID AS org_id, uoc.fullName AS fullname,
                              uoc.userProfileImgUrl AS profile_image, uoc.userOrgName AS org_name, uoc.designation,
                              ka.total_points,
                              ROW_NUMBER() OVER (PARTITION BY uoc.userParentID
                                                 ORDER BY ka.total_points DESC, ka.last_credit_date DESC) AS row_num
                       FROM uoc JOIN karma_aggregated ka ON uoc.userID = ka.userid
                       WHERE uoc.userParentID IS NOT NULL AND uoc.userParentID != ''""")
        rows, orgs = con.execute("SELECT COUNT(*), COUNT(DISTINCT org_id) FROM leaderboard_final").fetchone()
        print(f"MP top-learner rows: {rows:,} | orgs: {orgs:,}", flush=True)
        out = f"{temp_dir}/leaderboard_final.parquet"
        con.execute(f"COPY leaderboard_final TO '{out}' (FORMAT PARQUET)")
        con.close()

        final = (spark.read.parquet(out)
                 .select(F.col("org_id"), F.col("row_num").cast("integer"), "designation", "fullname", "org_name",
                         "profile_image", F.col("total_points").cast("integer").alias("total_learning_hours"),
                         F.col("total_points").cast("integer"), "userid"))
        final.orderBy("org_id", "row_num").show(10, truncate=False)
        if dry_run:
            print("dry run - Postgres not written", flush=True)
            return

        # all MP org ids (state + every MP org), so an MP org with no points this week
        # doesn't keep showing its monthly list
        pg_replace_rows(final, config, TOP_LEARNERS_TABLE, TOP_LEARNERS_STAGE, "org_id", d.mp_ids,
                            "org_id, row_num, designation, fullname, org_name, profile_image, "
                            "total_learning_hours, total_points, userid")
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


# ------------------------------------------------------------------ main
def create_spark(config):
    os.environ["PYSPARK_SUBMIT_ARGS"] = "--packages org.postgresql:postgresql:42.6.0 pyspark-shell"
    return (SparkSession.builder.appName("MP State Learning Week")
            .master("local[*]")
            .config("spark.driver.memory", "18g")
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
            .config("spark.sql.caseSensitive", "true")
            .getOrCreate())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true", help="compute and print only, write nothing")
    ap.add_argument("--only", choices=["top", "users", "mdo"], help="run only one part")
    args = ap.parse_args()

    if not (RUN_FROM <= date.today() <= RUN_UNTIL) and not args.dry_run:
        print(f"{date.today()}: outside {RUN_FROM} .. {RUN_UNTIL} - nothing to do")
        return

    start = time.time()
    print(f"[START] MP learning week {datetime.now():%Y-%m-%d %H:%M:%S} | window {WEEK_START} .. {WEEK_END} | "
          f"dry_run={args.dry_run}", flush=True)
    config = create_config(get_environment_config())
    spark = create_spark(config)
    try:
        d = WeekData(spark, config)
        if args.only in (None, "top"):
            top_learners(d, spark, config, args.dry_run)
        if args.only in (None, "users"):
            user_leaderboard(d, config, args.dry_run)
        if args.only in (None, "mdo"):
            mdo_leaderboard(d, spark, config, args.dry_run)
    finally:
        spark.stop()
    print(f"[END] done in {time.time() - start:.0f}s", flush=True)


if __name__ == "__main__":
    main()

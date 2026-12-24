"""
monthly-report.py — Monthly analytics report (single script)

All numbers are ALL-TIME up to the day the script is run.
Prints summary tables per section and writes detailed CSVs to:
    <OUTPUT_ROOT>/<YYYY-MM-DD>/<name>.csv   (date = execution day)

Usage:
    python monthly-report.py                                  # all default sections
    python monthly-report.py --sections unenrol,lp,bharat_kalp
    python monthly-report.py --sections chs                   # CHS bands (off by default)

Sections:
    unenrol, help_page, lp, bharat_kalp, external_training, achievements,
    peer_validation, adi_karmayogi, apar, chs
"""
import findspark
findspark.init()

import argparse
import glob
import os
import shutil
import sys
import traceback
from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

# =============================================================================
# CONFIG
# =============================================================================
WAREHOUSE = "/home/analytics/pyspark/warehouse"
CACHE_PQ = "/home/analytics/pyspark/data-res/pq_files/cache_pq"
OUTPUT_ROOT = "/home/analytics/pyspark/output/monthly_report"

PATHS = {
    "content":         f"{WAREHOUSE}/content",
    "user_enrolments": f"{WAREHOUSE}/user_enrolments",
    "user_detail":     f"{WAREHOUSE}/user_detail",
    "unenrol_audit":   f"{CACHE_PQ}/unenrolledUserAudit",
    "acbp_v2":         f"{CACHE_PQ}/acbp_v2",   # falls back to cache_pq/acbp* if this exact name is missing
    "chs_non_scorm":   "/home/analytics/pyspark/output/non_scorm_chs_july",
    "chs_scorm":       "/home/analytics/pyspark/output/scorm_chs_july",
    # ---- not shared yet: section is skipped while this is None ----
    "help_page_events": None,   # telemetry / clickstream for content portal help page
}

# Cassandra tables (keyspace, table)
CASSANDRA_TABLES = {
    "achievements":        ("sunbird", "learner_achievements_v2"),
    "external_enrolments": ("sunbird_courses", "user_external_training_enrolments"),
}

# --- External trainings: (training_id, title) ---
EXTERNAL_TRAININGS = [
    ("do_114565984888807424177",   "Sample external training event"),
    ("do_1145771081784934401402",  "Training on E-Office"),
    ("do_1145807919233515521646",  "Rashtriya Karmayogi Large Scale Jan Seva Program"),
    ("do_1145809651747143681663",  "Rashtriya Karmayogi Large Scale Jan Seva Program - Phase 1"),
    ("do_1145809860256563201694",  "Rashtriya Karmayogi Large Scale Jan Seva Program Phase 2 Lead Trainer"),
    ("do_1145809866344038401632",  "Rashtriya Karmayogi Large Scale Jan Seva Program Phase 2 Master Trainer"),
    ("do_1145863091947356161958",  "Test Training Title"),
    ("do_1145955412339998721147",  "Ethics In Public Services"),
    ("do_1145955445164523521283",  "Budget Process, Utilization, Effective Control, Audit Financial Mangmt"),
    ("do_1145955486135582721258",  "साइबर सुरक्षा एवं प्रबंधन"),
    ("do_1145955512740659201289",  "Conduct Rules and Departmental Enquiry"),
    ("do_114603426068144128180",   "Karmayogi Kartavya Karyakram"),
    ("do_11462032996313497611372", "National Seminar on  National food security act 2013"),
    ("do_11462526441028812811765", "Post Assessment for Training Program for Returning Officer (RO)"),
    ("do_11463452044252774411294", "Training Programme for District Election Officers (10-11 August 2026)"),
    ("do_11463452717440204812020", "Training Programme for District Election Officers (10-11 August 2026)"),
    ("do_1146359879578992641532",  "Rashtriya Karmayogi Large Scale Jan Seva Program - Phase 1"),
    ("do_11464025177695027211483", "National Employee Relations Conference 2026"),
    ("do_114641550632337408149",   "Training Programme for Returning Officers (ROs) (17 -21 August 2026)"),
    ("do_1146542315402280961444",  "COMMON TRAINING PROGRAM KARNATAKA PUBLIC WORKS DEPARTMENT"),
]

# Project root for peer-validation helpers (constants/, dfutil/, jobs/)
try:
    _DEFAULT_PROJECT_ROOT = str(Path(__file__).resolve().parents[2])
except IndexError:
    _DEFAULT_PROJECT_ROOT = str(Path(__file__).resolve().parent)
PROJECT_ROOT = os.environ.get("MONTHLY_REPORT_PROJECT_ROOT", _DEFAULT_PROJECT_ROOT)

ACHIEVEMENTS_SINCE = "2026-05-09"   # "unique users who created achievements post <date>"
CHS_LABEL = "JULY"

# --- Learning Pathway ---
LP_SUB_TYPE = "Learning Pathway"

# --- Adi Karmayogi ---
ADI_MDO_ID = "01463386321112268815211"
ADI_CONTENT_IDS = [
    "do_1146147730211799041852", "do_1145820596829224961683", "do_11462111413907456011449",
    "do_1143095747758080001391", "do_1144370638713487361226", "do_1141015478275522561180",
    "do_1146443552466862081292", "do_1145813856306216961664", "do_1145807719107051521722",
    "do_1145808384624558081692", "do_113510483308945408119",  "do_11436688386405171211756",
    "do_11436352677343232011410", "do_11436131717359206413",  "do_1146054545293066241187",
    "do_1145228683127685121138", "do_1138431041701724161194", "do_1145802841686016001677",
    "do_1143345324020039681510", "do_1144624400970301441236", "do_1143173127268352001724",
    "do_114536148444946432159",  "do_11436194649415680011020", "do_114361995832442880180",
    "do_114475320113340416155",  "do_11436704742685900811804", "do_1143315667586252801203",
    "do_1143888350078484481188",
]

# --- Bharat Kalp: fixed set of 18 users × 18 courses ---
BHARAT_KALP_USER_IDS = [
    "0baae9bc-d4e8-4ba8-a4c7-1a071dd136ff", "da7d9aac-6160-4bb5-8d52-44ef42ece1ac",
    "edea3f44-d219-4099-9696-b352d3d0d608", "4563222d-245f-4664-a5f7-868c9d918d23",
    "fefecd7d-2e39-4031-8cd8-48441bfdc899", "9b106357-b3cf-4d18-8bdd-16782983c113",
    "1fa7e905-6c4c-4358-9d23-8dcda016ec9c", "b2172386-2d9d-4281-a0eb-b1e99e3b7ef4",
    "2649edab-a6e5-4f40-b1ca-f9a90f4cdc0f", "33a05c03-ce2f-4932-b55b-496d338aa6cc",
    "b8b8e824-7c06-40af-abf5-e112f9bf0132", "183ed859-5ad6-41f4-8387-91b41c6fe8da",
    "28784fe2-52d5-4382-9030-31693a31fb32", "28a4bf04-e1b2-4090-8859-392a69a136f2",
    "464f346f-2a4e-4191-8a9f-0915a0984942", "b2fc8824-9cb0-4fbe-98c3-b1954d63c76c",
    "b9852b3d-2035-4f29-bda1-68e064abd235", "d09644d7-1fef-4577-a93c-ea28eabf8699",
]
BHARAT_KALP_CONTENT_IDS = [
    "do_113952147264946176170", "do_114341467772108800185", "do_1145108328027914241448",
    "do_113955620332421120130", "do_11391672014338457611",  "do_113956369201438720137",
    "do_1144484429118095361671", "do_11425303493053644813", "do_1144207285264302081775",
    "do_1143613347908812801129", "do_113829161015566336171", "do_11436613676448153616",
    "do_1141065817229475841277", "ext_114572344033329152141", "do_1144207319222026241378",
    "do_1140561554800394241156", "do_1145820596829224961683", "do_1145983585174159361177",
]

# --- Peer validation: courses for the detailed peer-review CSV ([] = all courses) ---
PEER_REVIEW_COURSE_FILTER = []
# PEER_REVIEW_COURSE_FILTER = [
#     "do_114371136825573376161", "do_114371167997878272169", "do_1145242891094835201284",
# ]

DEFAULT_SECTIONS = [
    "unenrol", "help_page", "lp", "bharat_kalp", "external_training",
    "achievements", "peer_validation", "adi_karmayogi", "apar",
]

# Set in main()
RUN_DIR = None


class SectionSkipped(Exception):
    """Raised when a section can't run because its data source isn't configured."""


# =============================================================================
# HELPERS
# =============================================================================
def banner(title):
    print("\n" + "=" * 110)
    print(f"  {title}")
    print("=" * 110)


def sub(title):
    print(f"\n── {title} " + "─" * max(0, 100 - len(title)))


def kv(label, value):
    v = f"{value:,}" if isinstance(value, int) else str(value)
    print(f"  {label:<70} {v}")


def show(df: DataFrame, n=1000):
    df.show(n, truncate=False)


def pick_col(df: DataFrame, candidates, required=True):
    """Return the first column (case-insensitive) present in df from candidates."""
    lower = {c.lower(): c for c in df.columns}
    for c in candidates:
        if c.lower() in lower:
            return lower[c.lower()]
    if required:
        raise ValueError(f"None of {candidates} found. Available columns: {df.columns}")
    return None


_PROJECT_CONFIG = None


def project_config():
    """Your existing env config (jobs.config / jobs.default_config), loaded once."""
    global _PROJECT_CONFIG
    if _PROJECT_CONFIG is None:
        if PROJECT_ROOT not in sys.path:
            sys.path.append(PROJECT_ROOT)
        from jobs.default_config import create_config
        from jobs.config import get_environment_config
        _PROJECT_CONFIG = create_config(get_environment_config())
    return _PROJECT_CONFIG


def cassandra_host():
    cfg = project_config()
    for attr in ("sparkCassandraConnectionHost", "cassandraHost", "cassandraConnectionHost"):
        host = getattr(cfg, attr, None)
        if host:
            return host
    return None


def read_cassandra_table(spark, keyspace: str, table: str) -> DataFrame:
    """Read data from Cassandra table (host taken from the project config)"""
    reader = spark.read \
        .format("org.apache.spark.sql.cassandra") \
        .options(table=table, keyspace=keyspace)
    host = cassandra_host()
    if host:
        reader = reader.option("spark.cassandra.connection.host", host)
    return reader.load()


def csv_safe(df: DataFrame) -> DataFrame:
    """CSV can't hold complex types: flatten array<string> with commas, rest to JSON."""
    for name, t in df.dtypes:
        if t == "array<string>":
            df = df.withColumn(name, F.concat_ws(",", F.col(name)))
        elif t.startswith(("array", "map", "struct")):
            df = df.withColumn(name, F.to_json(F.col(name)))
    return df


def write_csv(df: DataFrame, name: str):
    out_dir = os.path.join(RUN_DIR, f"_{name}")
    (csv_safe(df).coalesce(1).write.mode("overwrite")
        .option("header", True).option("quoteAll", True)
        .option("quote", '"').option("escape", '"')
        .csv(out_dir))
    parts = glob.glob(os.path.join(out_dir, "part-*.csv"))
    if parts:  # local FS: rename part file to <name>.csv
        final = os.path.join(RUN_DIR, f"{name}.csv")
        shutil.move(parts[0], final)
        shutil.rmtree(out_dir, ignore_errors=True)
        print(f"  ↳ CSV written: {final}")
    else:
        print(f"  ↳ CSV written (dir): {out_dir}")


_CACHE = {}


def load(spark, key):
    path = PATHS.get(key)
    if not path:
        raise SectionSkipped(f"PATHS['{key}'] is not configured")
    if key not in _CACHE:
        if not os.path.exists(path) and "://" not in path:
            # find e.g. cache_pq/acbp, cache_pq/acbp_v2.parquet …
            base = os.path.basename(path).split("_")[0]
            matches = sorted(glob.glob(os.path.join(os.path.dirname(path), f"{base}*")))
            if not matches:
                raise FileNotFoundError(f"{path} not found and nothing matching '{base}*' beside it")
            print(f"  (using {matches[0]} — {path} not found)")
            path = matches[0]
        _CACHE[key] = spark.read.parquet(path)
    return _CACHE[key]


def load_cassandra(spark, key):
    if key not in _CACHE:
        _CACHE[key] = read_cassandra_table(spark, *CASSANDRA_TABLES[key])
    return _CACHE[key]


def content_df(spark) -> DataFrame:
    """Standardised content: content_id, content_name, content_sub_type, content_status."""
    if "content_std" not in _CACHE:
        df = load(spark, "content")
        _CACHE["content_std"] = df.select(
            F.col(pick_col(df, ["content_id", "courseID", "identifier"])).alias("content_id"),
            F.col(pick_col(df, ["content_name", "name", "courseName"])).alias("content_name"),
            F.col(pick_col(df, ["content_sub_type", "contentSubType", "primaryCategory"])).alias("content_sub_type"),
            F.col(pick_col(df, ["content_status", "status", "courseStatus"])).alias("content_status"),
        ).dropDuplicates(["content_id"]).cache()
    return _CACHE["content_std"]


def enrolment_df(spark) -> DataFrame:
    """All enrolment columns, with user_id / content_id / certificate_id standardised + is_completed."""
    if "enrol_std" not in _CACHE:
        df = load(spark, "user_enrolments")
        for cands, dst in ((["user_id", "userID"], "user_id"),
                           (["content_id", "courseID", "courseid"], "content_id"),
                           (["certificate_id", "certificateID"], "certificate_id")):
            src = pick_col(df, cands)
            if src != dst:
                df = df.withColumnRenamed(src, dst)
        _CACHE["enrol_std"] = df.withColumn(
            "is_completed", (F.length(F.coalesce(F.col("certificate_id"), F.lit(""))) > 5).cast("int"))
    return _CACHE["enrol_std"]


def user_detail_df(spark) -> DataFrame:
    df = load(spark, "user_detail")
    for cands, dst in ((["user_id", "userID"], "user_id"), (["mdo_id", "userOrgID"], "mdo_id")):
        src = pick_col(df, cands)
        if src != dst:
            df = df.withColumnRenamed(src, dst)
    return df


def metrics(df: DataFrame, by=None) -> DataFrame:
    aggs = [F.count("*").alias("enrolments"),
            F.coalesce(F.sum("is_completed"), F.lit(0)).alias("completions")]
    return df.groupBy(*by).agg(*aggs) if by else df.agg(*aggs)


def ids_df(spark, ids, col_name) -> DataFrame:
    return spark.createDataFrame([(i,) for i in dict.fromkeys(ids)], [col_name])


def print_totals(df: DataFrame, label_prefix=""):
    r = df.agg(F.count("*").alias("e"), F.coalesce(F.sum("is_completed"), F.lit(0)).alias("c"),
               F.countDistinct("user_id").alias("u"), F.countDistinct("content_id").alias("k")).first()
    kv(f"{label_prefix}Total enrolments", int(r["e"]))
    kv(f"{label_prefix}Total completions", int(r["c"]))
    kv(f"{label_prefix}Unique users enrolled", int(r["u"]))
    kv(f"{label_prefix}Distinct contents with enrolments", int(r["k"]))


# =============================================================================
# 1) UNENROLMENTS
# =============================================================================
def section_unenrol(spark):
    banner("1) UNENROLMENTS")
    df = load(spark, "unenrol_audit")
    cid = pick_col(df, ["content_id", "contentid", "courseid", "course_id", "courseId"])
    if cid != "content_id":
        df = df.withColumnRenamed(cid, "content_id")

    df = df.join(content_df(spark).select("content_id", F.col("content_name").alias("name")),
                 "content_id", "left")
    kv("Total unenrolments", df.count())

    sub("Content-wise unenrolments")
    by_content = df.groupBy("content_id", "name").agg(F.count("*").alias("unenrolled_count")) \
                   .orderBy(F.desc("unenrolled_count"))
    show(by_content, 50)
    write_csv(by_content, "01_unenrolment_content_wise")
    write_csv(df, "01_unenrolment_details")


# =============================================================================
# 2) CONTENT PORTAL HELP PAGE
# =============================================================================
def section_help_page(spark):
    banner("2) CONTENT PORTAL HELP PAGE")
    # TODO: plug in the real source — expects one row per click with user id + timestamp
    df = load(spark, "help_page_events")
    uid = pick_col(df, ["user_id", "uid", "actor_id", "userID"])
    r = df.agg(F.count("*").alias("clicks"), F.countDistinct(uid).alias("users")).first()
    kv("Help page clicks", int(r["clicks"]))
    kv("Unique users", int(r["users"]))


# =============================================================================
# 3) LEARNING PATHWAY
# =============================================================================
def section_lp(spark):
    banner("3) LEARNING PATHWAY")
    lp = content_df(spark).filter(F.col("content_sub_type") == LP_SUB_TYPE).cache()
    kv("Total Learning Pathways", lp.count())

    sub("Content count by status")
    show(lp.groupBy("content_status").agg(F.count("*").alias("content_count")).orderBy("content_status"))

    enr = enrolment_df(spark).join(lp, "content_id", "inner")
    sub("Enrolments & completions — total")
    print_totals(enr)

    sub("Enrolments & completions — content-wise")
    cw = lp.join(metrics(enr, ["content_id"]), "content_id", "left") \
           .fillna(0, ["enrolments", "completions"]) \
           .select("content_id", "content_name", "content_status", "enrolments", "completions") \
           .orderBy(F.desc("enrolments"))
    show(cw)
    write_csv(cw, "03_learning_pathway_content_wise")
    write_csv(enr, "03_learning_pathway_enrolment_details")


# =============================================================================
# 4) BHARAT KALP
# =============================================================================
def section_bharat_kalp(spark):
    banner("4) BHARAT KALP")
    kv("Users in list", len(set(BHARAT_KALP_USER_IDS)))
    kv("Courses in list", len(set(BHARAT_KALP_CONTENT_IDS)))

    enr = enrolment_df(spark) \
        .filter(F.col("user_id").isin(BHARAT_KALP_USER_IDS) & F.col("content_id").isin(BHARAT_KALP_CONTENT_IDS)) \
        .join(content_df(spark).select("content_id", "content_name"), "content_id", "left") \
        .cache()

    sub("Total")
    print_totals(enr)

    sub("Content-wise")
    cw = ids_df(spark, BHARAT_KALP_CONTENT_IDS, "content_id") \
        .join(content_df(spark).select("content_id", "content_name"), "content_id", "left") \
        .join(metrics(enr, ["content_id"]), "content_id", "left") \
        .fillna(0, ["enrolments", "completions"]) \
        .orderBy(F.desc("enrolments"), F.desc("completions"))
    show(cw)

    sub("User-wise")
    uw = ids_df(spark, BHARAT_KALP_USER_IDS, "user_id") \
        .join(metrics(enr, ["user_id"]), "user_id", "left") \
        .fillna(0, ["enrolments", "completions"]) \
        .orderBy(F.desc("enrolments"), F.desc("completions"))
    show(uw)

    write_csv(cw, "04_bharat_kalp_content_wise")
    write_csv(uw, "04_bharat_kalp_user_wise")
    write_csv(enr, "04_bharat_kalp_enrolment_details")


# =============================================================================
# 5a) EXTERNAL TRAININGS
# =============================================================================
def section_external_training(spark):
    banner("5a) EXTERNAL TRAININGS")
    trainings = spark.createDataFrame(EXTERNAL_TRAININGS, ["content_id", "name"])
    enrols = load_cassandra(spark, "external_enrolments") \
        .withColumnRenamed("contextid", "content_id") \
        .join(trainings, "content_id", "inner").cache()

    tw = trainings.join(enrols.groupBy("content_id").agg(F.count("*").alias("enrolment_count")),
                        "content_id", "left") \
                  .fillna(0, ["enrolment_count"]) \
                  .select("content_id", "name", "enrolment_count") \
                  .orderBy("content_id")

    kv("Total external trainings enrolments", enrols.count())
    kv("Total external trainings", len(EXTERNAL_TRAININGS))

    sub("Training-wise enrolment breakdown")
    show(tw)
    write_csv(tw, "05_external_training_wise")
    write_csv(enrols, "05_external_training_enrolment_details")


# =============================================================================
# 5b) ACHIEVEMENTS
# =============================================================================
def section_achievements(spark):
    banner("5b) ACHIEVEMENTS")
    df = load_cassandra(spark, "achievements") \
        .filter(F.col("contexttype") == "achievements").cache()
    since = F.lit(f"{ACHIEVEMENTS_SINCE} 00:00:00").cast("timestamp")

    kv("Total unique users with achievements", df.select("userid").distinct().count())
    kv(f"Unique users who created achievements post {ACHIEVEMENTS_SINCE} till today",
       df.filter(F.col("createdon") > since).select("userid").distinct().count())

    sub(f"Sample achievements created post {ACHIEVEMENTS_SINCE}")
    df.filter(F.col("createdon") > since).show(10, truncate=False)


# =============================================================================
# 6) PEER VALIDATION
# =============================================================================
def section_peer_validation(spark):
    banner("6) PEER VALIDATION")
    config = project_config()   # also puts PROJECT_ROOT on sys.path
    from constants.ParquetFileConstants import ParquetFileConstants as PFC
    from dfutil.utils import utils
    es_host = config.sparkIGotElasticsearchConnectionHost
    es_port = config.sparkElasticsearchConnectionPort
    query = {"bool": {"must": [{"match": {"contextType": "peerValidationSurvey"}}]}}

    # ---- Forms ----
    forms_raw = utils.read_elasticsearch_data_scroll(
        spark, es_host, es_port, "fs-forms-alias-v2",
        fields=["formId", "contextType", "title", "version", "status", "createdBy",
                "additionalProperties", "createdFor", "endDate", "createdDate"],
        query=query)
    forms = forms_raw \
        .withColumn("endDate", F.from_unixtime(F.col("endDate") / 1000).cast("timestamp")) \
        .withColumn("createdDate", F.from_unixtime(F.col("createdDate") / 1000).cast("timestamp")) \
        .select(
            F.col("formId").alias("form_id"), "title", "createdBy", "createdFor", "status",
            "endDate", "createdDate",
            F.col("additionalProperties.identifier").alias("course_id"),
            F.col("additionalProperties.triggerAfter").cast("int").alias("min_trigger_days"),
            F.col("additionalProperties.completionLookBack").cast("int").alias("max_trigger_days"),
            F.col("additionalProperties.isSpvCreated").alias("is_spv_created"),
            F.col("additionalProperties.submissionCount").alias("submissions"),
        ) \
        .withColumn("first_trigger_start", F.date_sub(F.col("createdDate"), F.col("max_trigger_days"))) \
        .withColumn("first_trigger_end", F.current_date())
    # one row per (form, createdFor org) — used for eligibility
    forms_org = forms.withColumn("org", F.explode_outer("createdFor")) \
                     .withColumn("form_org_id", F.col("org.orgId")).drop("org", "createdFor").cache()
    # one row per form — used for counts / summaries
    forms_one = forms.drop("createdFor").dropDuplicates(["form_id"]).cache()

    sub("Status-wise breakdown of forms")
    show(forms_one.groupBy("status").agg(F.count("*").alias("forms_count")).orderBy("status"))
    kv("Total peer validation forms", forms_one.count())

    # ---- Forms created-by details ----
    user_org = spark.read.parquet(PFC.USER_ORG_COMPUTED_FILE)
    org_name_col = pick_col(user_org, ["userOrgName", "orgName", "mdo_name"], required=False)
    user_org_sel = user_org.select(
        F.col("userID").alias("createdBy"),
        F.col("userOrgID").alias("Created By Org ID"),
        (F.col(org_name_col) if org_name_col else F.lit(None).cast("string")).alias("Created By Org Name"),
    ).dropDuplicates(["createdBy"])
    created_by = forms_one.join(user_org_sel, "createdBy", "left").select(
        F.col("form_id").alias("Form ID"), F.col("createdBy").alias("Created By ID"),
        "Created By Org ID", "Created By Org Name", F.col("status").alias("Status"),
        F.col("createdDate").alias("Created Date"),
    ).orderBy("Created Date")
    sub("Forms created-by details")
    show(created_by)
    write_csv(created_by, "06_peer_validation_forms_created_by")

    # ---- Submissions ----
    subs = utils.read_elasticsearch_data_scroll(
        spark, es_host, es_port, "fs-forms-data-alias-v2",
        fields=["formId", "contextType", "version", "status", "contextOrgId", "contextName",
                "contextId", "responses", "fullName", "peerReviews", "submittedBy", "submittedDate"],
        query=query)
    subs = subs.join(forms_one.select(F.col("form_id").alias("formId")), "formId", "left_semi").cache()

    responses = subs.withColumn("response", F.explode_outer("responses")).select(
        F.col("formId").alias("form_id"),
        F.col("contextId").alias("course_id"),
        F.col("contextName").alias("course_name"),
        F.col("response.question").alias("question"),
        F.col("response.answer").alias("answer"),
        F.col("response.answerType").alias("question_type"),
        F.col("submittedBy").alias("submitted_by"),
        F.from_unixtime(F.col("submittedDate") / 1000).cast("timestamp").alias("submitted_at"),
    )
    write_csv(responses, "06_peer_validation_user_responses")

    peers = subs.withColumn("peerReview", F.explode_outer("peerReviews")).select(
        F.col("formId").alias("form_id"),
        F.col("contextId").alias("course_id"),
        F.col("contextName").alias("course_name"),
        F.col("peerReview.peerId").alias("peer_id"),
        F.col("peerReview.status").alias("peer_status"),
        F.from_unixtime(F.col("peerReview.reviewedAt") / 1000).cast("timestamp").alias("reviewed_at"),
        F.col("peerReview.designation").alias("designation"),
        F.col("submittedBy").alias("submitter_uuid"),
    ).cache()
    peer_detail = peers.filter(F.col("course_id").isin(PEER_REVIEW_COURSE_FILTER)) \
        if PEER_REVIEW_COURSE_FILTER else peers
    write_csv(peer_detail, "06_peer_validation_peer_reviews")

    peer_counts = peers.groupBy("form_id").agg(
        F.countDistinct("peer_id").alias("Total Peers"),
        F.countDistinct(F.when(F.col("peer_status") == "APPROVED", F.col("peer_id"))).alias("Total Peer Approved"),
        F.countDistinct(F.when(F.col("peer_status") == "REJECTED", F.col("peer_id"))).alias("Total Peer Rejected"),
        F.countDistinct(F.when(F.col("peer_status") == "NA", F.col("peer_id"))).alias("Peer No Action Taken"),
    )

    # ---- Eligible users ----
    enrol = spark.read.parquet(PFC.ENROLMENT_COMPUTED_PARQUET_FILE).select(
        F.col("userID").alias("user_id"), F.col("courseID").alias("course_id"),
        "firstCompletedOn", "certificateID", "dbCompletionStatus",
    ).filter(F.col("certificateID").isNotNull() & (F.col("certificateID") != "")
             & (F.col("dbCompletionStatus") == "2")) \
     .withColumn("firstCompletedOn_date",
                 F.to_date(F.date_format(F.col("firstCompletedOn"), PFC.DATE_TIME_FORMAT)))
    user_org_ids = user_org.select(F.col("userID").alias("user_id"), "userOrgID")

    # null is_spv_created is treated as False (previously such forms were silently dropped)
    spv = F.coalesce(F.col("is_spv_created").cast("boolean"), F.lit(False))
    eligible = enrol.join(user_org_ids, "user_id", "left") \
        .join(forms_org, "course_id", "inner") \
        .filter((spv | (F.col("userOrgID") == F.col("form_org_id")))
                & F.col("firstCompletedOn_date").between(F.col("first_trigger_start"), F.col("first_trigger_end"))) \
        .groupBy("form_id").agg(F.countDistinct("user_id").alias("Eligible Count"))

    courses = spark.read.parquet(PFC.CONTENT_COMPUTED_PARQUET_FILE).select(
        F.col("courseID").alias("course_id"), F.col("courseName").alias("Course Name")
    ).dropDuplicates(["course_id"])

    # ---- Diagnostic: forms that have no match in each source ----
    sub("Forms missing from each source (these were dropped by the old inner joins)")
    kv("Total forms", forms_one.count())
    kv("  course_id not in content parquet", forms_one.join(courses, "course_id", "left_anti").count())
    kv("  no submissions / peer reviews", forms_one.join(peer_counts, "form_id", "left_anti").count())
    kv("  zero eligible users", forms_one.join(eligible, "form_id", "left_anti").count())

    # ---- Summary: one row per form (all statuses), left joins so nothing is dropped ----
    count_cols = ["Eligible Count", "Total Peers", "Total Peer Approved",
                  "Total Peer Rejected", "Peer No Action Taken"]
    summary = forms_one \
        .join(courses, "course_id", "left") \
        .join(peer_counts, "form_id", "left") \
        .join(eligible, "form_id", "left") \
        .fillna(0, count_cols) \
        .select(F.col("form_id").alias("Form ID"),
                F.col("course_id").alias("Course ID"),
                F.coalesce(F.col("Course Name"), F.col("title")).alias("Course Name"),
                F.col("status").alias("Form Status"),
                F.col("createdDate").alias("Created Date"),
                F.col("endDate").alias("End Date"),
                "Eligible Count",
                F.coalesce(F.col("submissions").cast("long"), F.lit(0)).alias("Submissions"),
                *count_cols[1:]) \
        .orderBy("Form Status", "Course ID")
    kv("Forms in summary", summary.count())
    sub("Form status-wise breakdown in summary")
    show(summary.groupBy("Form Status").agg(F.count("*").alias("forms_count")).orderBy("Form Status"))
    sub("Course-level peer validation summary")
    show(summary, 500)
    write_csv(summary, "06_peer_validation_course_summary")


# =============================================================================
# 7) ADI KARMAYOGI
# =============================================================================
def section_adi_karmayogi(spark):
    banner("7) ADI KARMAYOGI")
    users = user_detail_df(spark).filter(F.col("mdo_id") == ADI_MDO_ID).select("user_id").distinct().cache()
    kv(f"Users in Adi Karmayogi (mdo_id={ADI_MDO_ID})", users.count())

    courses = ids_df(spark, ADI_CONTENT_IDS, "content_id") \
        .join(content_df(spark).select("content_id", "content_name", "content_status"), "content_id", "left")
    kv("Courses made available (hardcoded list)", len(set(ADI_CONTENT_IDS)))
    kv("  of which Live in content table",
       courses.filter(F.lower(F.col("content_status")) == "live").count())

    enr_all = enrolment_df(spark).filter(F.col("content_id").isin(ADI_CONTENT_IDS))
    enr_adi = enr_all.join(users, "user_id", "left_semi").cache()

    sub("Adi Karmayogi users on Adi Karmayogi courses")
    print_totals(enr_adi)
    sub("All users on Adi Karmayogi courses")
    print_totals(enr_all)

    sub("Content-wise")
    m_adi = metrics(enr_adi, ["content_id"]).withColumnRenamed("enrolments", "adi_user_enrolments") \
                                             .withColumnRenamed("completions", "adi_user_completions")
    m_all = metrics(enr_all, ["content_id"]).withColumnRenamed("enrolments", "all_user_enrolments") \
                                             .withColumnRenamed("completions", "all_user_completions")
    cw = courses.join(m_adi, "content_id", "left").join(m_all, "content_id", "left") \
                .fillna(0).orderBy(F.desc("adi_user_enrolments"))
    show(cw)
    write_csv(cw, "07_adi_karmayogi_content_wise")


# =============================================================================
# 8) CA / APAR
# =============================================================================
def section_apar(spark):
    banner("8) CA / APAR PLANS")
    df = load(spark, "acbp_v2").select("planid", "name", "createdat", "status", "plantype").cache()
    kv("Total plans", df.count())

    sub("Plans by plan type")
    by_type = df.groupBy("plantype").agg(F.count("*").alias("plan_count")).orderBy("plantype")
    show(by_type)

    sub("Plans by plan type × status")
    by_type_status = df.groupBy("plantype", "status").agg(F.count("*").alias("plan_count")) \
                       .orderBy("plantype", "status")
    show(by_type_status)

    write_csv(by_type_status, "08_apar_plantype_status")
    write_csv(df, "08_apar_plan_details")


# =============================================================================
# 9) CHS BANDS (off by default — run with --sections chs)
# =============================================================================
def section_chs(spark):
    banner("9) COURSE HEALTH SCORE (CHS) BANDS")
    # TODO: code that computes these metrics hasn't been shared yet:
    # print(f"{'Total Live Courses':55} {total_live_courses:,}")
    # print(f"{'Live Courses published before 3 months (≥ 90 days)':55} {live_before_3m:,}")
    # print(f"{'Live Non-SCORM Courses published before 3 months (CHS eligible)':55} {eligible_courses:,}")
    # print(f"{'Courses with CHS computed':55} {chs_computed:,}")
    # print(f"{'Eligible courses without CHS':55} {eligible_without_chs:,}")
    # print(f"{'Extra courses with CHS (not currently eligible)':55} {extra_with_chs:,}")

    def add_band(df, score_col, band_col):
        return df.withColumn(band_col,
                             F.when(F.col(score_col) <= 40, "Poor (0-40)")
                              .when(F.col(score_col) <= 70, "Average (41-70)")
                              .otherwise("Good (71-100)"))

    for key, label in (("chs_non_scorm", "NON-SCORM"), ("chs_scorm", "SCORM")):
        df = spark.read.option("header", True).option("inferSchema", True).csv(PATHS[key])
        df = add_band(df, "total_health_score", "band")
        sub(f"{label} {CHS_LABEL} Health Score Breakdown")
        bands = df.groupBy("band").agg(F.count("*").alias("course_count")).orderBy("band")
        show(bands)
        write_csv(bands, f"09_chs_{label.lower().replace('-', '_')}_bands")


# =============================================================================
# MAIN
# =============================================================================
SECTIONS = {
    "unenrol": section_unenrol,
    "help_page": section_help_page,
    "lp": section_lp,
    "bharat_kalp": section_bharat_kalp,
    "external_training": section_external_training,
    "achievements": section_achievements,
    "peer_validation": section_peer_validation,
    "adi_karmayogi": section_adi_karmayogi,
    "apar": section_apar,
    "chs": section_chs,
}


def parse_args():
    p = argparse.ArgumentParser(description="Monthly analytics report (all-time till execution day)")
    p.add_argument("--sections", default=",".join(DEFAULT_SECTIONS),
                   help=f"comma-separated, from: {', '.join(SECTIONS)}")
    return p.parse_args()


def main():
    global RUN_DIR
    args = parse_args()
    run_date = datetime.now().strftime("%Y-%m-%d")
    RUN_DIR = os.path.join(OUTPUT_ROOT, run_date)
    os.makedirs(RUN_DIR, exist_ok=True)

    os.environ["PYSPARK_SUBMIT_ARGS"] = (
        "--packages com.datastax.spark:spark-cassandra-connector_2.12:3.4.1,"
        "org.elasticsearch:elasticsearch-spark-30_2.12:8.11.0,"
        "org.postgresql:postgresql:42.6.0 pyspark-shell")
    spark = SparkSession.builder \
        .appName("Monthly Report") \
        .config("spark.sql.shuffle.partitions", "200") \
        .config("spark.driver.memory", "30g") \
        .config("spark.driver.maxResultSize", "3g") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    t0 = datetime.now()
    banner(f"MONTHLY REPORT  |  all-time till {run_date}  |  output {RUN_DIR}")
    if any(s in args.sections for s in ("external_training", "achievements")):
        try:
            print(f"  Cassandra host from config: {cassandra_host() or 'NOT FOUND — using Spark default'}")
        except Exception as e:
            print(f"  ⚠ Could not load project config for Cassandra host: {e}")

    status = {}
    for name in [s.strip() for s in args.sections.split(",") if s.strip()]:
        fn = SECTIONS.get(name)
        if not fn:
            status[name] = "UNKNOWN SECTION"
            continue
        try:
            fn(spark)
            status[name] = "OK"
        except SectionSkipped as e:
            print(f"  ⏭  Skipped: {e}")
            status[name] = f"SKIPPED ({e})"
        except Exception as e:
            traceback.print_exc()
            status[name] = f"FAILED ({type(e).__name__}: {e})"

    banner("RUN SUMMARY")
    for name, s in status.items():
        print(f"  {name:<20} {s}")
    print(f"\n  Duration: {datetime.now() - t0}")
    spark.stop()


if __name__ == "__main__":
    main()
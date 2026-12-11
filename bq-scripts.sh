# Copy user karma points to warehouse
SOURCE="/home/analytics/pyspark/data-res/pq_files/cache_pq/userKarmaPoints"
DEST="/home/analytics/pyspark/warehouse/"
echo "$(date '+%Y-%m-%d %H:%M:%S') - Starting userKarmaPoints copy"

if cp -rf "$SOURCE" "$DEST"; then
    echo "$(date '+%Y-%m-%d %H:%M:%S') - SUCCESS: userKarmaPoints copied/overwritten in warehouse"
else
    echo "$(date '+%Y-%m-%d %H:%M:%S') - ERROR: userKarmaPoints copy failed"
    exit 1
fi

# Set your project ID
PROJECT_ID="prj-kb-prd-looker-gcp-1014"

# Set the dataset name
DATASET_NAME="kb_prod_dataset"

# Cloud Storage folder name
STORAGE_FOLDER="kb_prod_avro"

# Set GCP project
gcloud config set project "$PROJECT_ID"

# Loop over each table
for TABLE_NAME in \
  "assessment_detail" \
  "bp_enrolments" \
  "cb_plan" \
  "content" \
  "content_resource" \
  "kcm_content_mapping" \
  "kcm_dictionary" \
  "org_hierarchy" \
  "user_detail" \
  "user_enrolments" \
  "event_details" \
  "event_enrolment_details" \
  "org_hierarchy_new" \
  "karma_coin_transaction" \
  "userKarmaPoints" \
  "cap_allocation_meta" \
  "cap_allocation_user_wise"
do

  echo "Processing table: $TABLE_NAME"

  LOCAL_PATH="/home/analytics/pyspark/warehouse/$TABLE_NAME"
  GCS_PATH="gs://$STORAGE_FOLDER/$TABLE_NAME"
  BQ_TABLE="$DATASET_NAME.$TABLE_NAME"

  # Check local Parquet files
  if ! compgen -G "$LOCAL_PATH/part*.parquet" > /dev/null; then
    echo "ERROR: No Parquet files found for $TABLE_NAME"
    exit 1
  fi

  # Delete existing Parquet files from GCS
  if gcloud storage ls "$GCS_PATH/*.parquet" >/dev/null 2>&1; then
    gcloud storage rm "$GCS_PATH/*.parquet"
  fi

  # Copy Parquet files to GCS
  gcloud storage cp "$LOCAL_PATH"/part*.parquet "$GCS_PATH/"

  # Delete existing BigQuery table
  bq rm -f "$BQ_TABLE"

  # Create empty BigQuery table
  bq mk --table "$BQ_TABLE"

  # Load data into BigQuery
  bq load \
    --project_id="$PROJECT_ID" \
    --source_format=PARQUET \
    "$BQ_TABLE" \
    "$GCS_PATH/*.parquet"

  # Delete GCS Parquet files after successful BQ load
  gcloud storage rm "$GCS_PATH/*.parquet"

  echo "Completed processing for table: $TABLE_NAME"

done

echo "All 17 tables processed successfully."

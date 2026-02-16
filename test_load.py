from google.cloud import bigquery, storage
import re

# -------- CONFIGURATION --------
PROJECT_ID = "curamando" 
DATASET_ID = "curamando_raw"    # BigQuery dataset
BUCKET_NAME = "curamando-de-case"
BASE_PREFIX = "telemetry/v1/"

# Datasets and corresponding table names
TABLES = {
    "devices": "raw_devices",
    "events": "raw_events"
}

# --------------------------------

# Initialize clients
bq_client = bigquery.Client(project=PROJECT_ID)
gcs_client = storage.Client(project=PROJECT_ID)
bucket = gcs_client.bucket(BUCKET_NAME)

# Function to list all parquet files for a given dataset
def list_parquet_files(dataset_name):
    blobs = bucket.list_blobs(prefix=BASE_PREFIX)
    files = []
    for blob in blobs:
        if blob.name.endswith(".parquet") and f"/{dataset_name}/" in blob.name:
            files.append(f"gs://{BUCKET_NAME}/{blob.name}")
    return files

# Function to extract drop_date from path
def extract_drop_date(uri):
    match = re.search(r"drop_date=(\d{4}-\d{2}-\d{2})", uri)
    if match:
        return match.group(1)
    return "unknown"

# Loop over datasets
for dataset_name, table_name in TABLES.items():
    print(f"\n--- Processing dataset: {dataset_name} ---")
    files = list_parquet_files(dataset_name)
    if not files:
        print(f"No files found for {dataset_name}. Skipping.")
        continue

    # Group files by drop_date for logging
    files_by_date = {}
    for uri in files:
        drop_date = extract_drop_date(uri)
        files_by_date.setdefault(drop_date, []).append(uri)

    for drop_date, uris in files_by_date.items():
        print(f"Loading {len(uris)} files for date {drop_date} into {table_name}...")

        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            autodetect=True,
            write_disposition="WRITE_APPEND",  # preserves Idempotent
            schema_update_options=[
                bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION  
            ]
        )

        try:
            load_job = bq_client.load_table_from_uri(
                uris,
                f"{PROJECT_ID}.{DATASET_ID}.{table_name}",
                job_config=job_config,
            )
            load_job.result()  
            print(f"✅ Loaded {load_job.output_rows} rows for date {drop_date}")

        except Exception as e:
            print(f"❌ Error loading date {drop_date}: {e}")

print("\nAll datasets processed.")

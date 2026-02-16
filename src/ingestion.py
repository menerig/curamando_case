from google.cloud import bigquery, storage
import re
from datetime import datetime
import uuid

# ----------------------------------------
# CONFIGURATION
# ----------------------------------------

PROJECT_ID = "curamando"
DATASET_ID = "curamando_raw"
BUCKET_NAME = "curamando-de-case"
BASE_PREFIX = "telemetry/v1/"

TABLES = {
    "devices": "raw_devices",
    "events": "raw_events",
}

# ----------------------------------------
# GCS UTILITIES
# ----------------------------------------

def list_parquet_files(bucket_name, base_prefix, dataset_name):
    client = storage.Client(project=PROJECT_ID)
    bucket = client.bucket(bucket_name)
    blobs = bucket.list_blobs(prefix=base_prefix)

    files_by_date = {}

    for blob in blobs:
        if blob.name.endswith(".parquet") and f"{dataset_name}/" in blob.name:
            uri = f"gs://{bucket_name}/{blob.name}"
            date = extract_drop_date(uri)
            if date:
                files_by_date.setdefault(date, []).append(uri)

    return files_by_date


def extract_drop_date(uri):
    match = re.search(r"drop_date=(\d{4}-\d{2}-\d{2})", uri)
    return match.group(1) if match else None


# ----------------------------------------
# INGESTION PIPELINE
# ----------------------------------------

class IngestionPipeline:

    def __init__(self, project_id, dataset_id, bucket_name, base_prefix):
        self.project_id = project_id
        self.dataset_id = dataset_id
        self.bucket_name = bucket_name
        self.base_prefix = base_prefix
        self.bq_client = bigquery.Client(project=project_id)
        self.load_id = str(uuid.uuid4())
        self.ingestion_ts = datetime.utcnow().isoformat()

    def delete_existing_date_partition(self, final_table, source_date):
        query = f"""
        DELETE FROM `{final_table}`
        WHERE _source_date = DATE('{source_date}')
        """
        self.bq_client.query(query).result()
        print(f"🗑️ Deleted existing partition for {source_date} (if existed)")

    def run_for_dataset(self, dataset_name, table_name):

        print(f"\n==============================")
        print(f"Dataset: {dataset_name} -> {table_name}")
        print(f"==============================")

        files_by_date = list_parquet_files(
            self.bucket_name,
            self.base_prefix,
            dataset_name
        )

        if not files_by_date:
            print("No files found")
            return

        final_table = f"{self.project_id}.{self.dataset_id}.{table_name}"

        for source_date, uris in files_by_date.items():

            print(f"\nProcessing {source_date} ({len(uris)} files)")

            # ----------------------------------------
            # 1️⃣ Create staging table
            # ----------------------------------------

            staging_table = (
                f"{self.project_id}.{self.dataset_id}."
                f"stg_{table_name}_{uuid.uuid4().hex[:8]}"
            )

            job_config = bigquery.LoadJobConfig(
                source_format=bigquery.SourceFormat.PARQUET,
                autodetect=True,
                write_disposition="WRITE_TRUNCATE",
            )

            load_job = self.bq_client.load_table_from_uri(
                uris,
                staging_table,
                job_config=job_config,
            )

            rows = load_job.result().output_rows
            print(f"✅ Loaded {rows} rows into staging")

            # ----------------------------------------
            # 2️⃣ Create raw table from staging schema (if not exists)
            # ----------------------------------------

            create_table_query = f"""
            CREATE TABLE IF NOT EXISTS `{final_table}`
            PARTITION BY _source_date
            AS
            SELECT
                *,
                CAST(NULL AS TIMESTAMP) AS _ingestion_timestamp,
                CAST(NULL AS DATE) AS _source_date,
                CAST(NULL AS STRING) AS _load_id
            FROM `{staging_table}`
            WHERE FALSE
            """

            self.bq_client.query(create_table_query).result()

            # ----------------------------------------
            # 3️⃣ Delete existing partition (idempotency)
            # ----------------------------------------

            self.delete_existing_date_partition(
                final_table,
                source_date
            )

            # ----------------------------------------
            # 4️⃣ Insert into raw with metadata
            # ----------------------------------------

            insert_query = f"""
            INSERT INTO `{final_table}`
            SELECT
                *,
                TIMESTAMP('{self.ingestion_ts}') AS _ingestion_timestamp,
                DATE('{source_date}') AS _source_date,
                '{self.load_id}' AS _load_id
            FROM `{staging_table}`
            """

            self.bq_client.query(insert_query).result()
            print("✅ Inserted data into raw table")

            # ----------------------------------------
            # 5️⃣ Drop staging table
            # ----------------------------------------

            self.bq_client.delete_table(staging_table, not_found_ok=True)
            print("🧹 Staging table cleaned up")

        print("\nAll files processed for this dataset.")


# ----------------------------------------
# RUN PIPELINE
# ----------------------------------------

if __name__ == "__main__":

    pipeline = IngestionPipeline(
        PROJECT_ID,
        DATASET_ID,
        BUCKET_NAME,
        BASE_PREFIX
    )

    for dataset_name, table_name in TABLES.items():
        pipeline.run_for_dataset(dataset_name, table_name)

    print("\n🎉 Ingestion pipeline finished.")

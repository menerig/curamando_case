from ingestion import IngestionPipeline

# ---------------- CONFIGURATION ----------------
PROJECT_ID = "curamando"
DATASET_ID = "curamando_raw"
BUCKET_NAME = "curamando-de-case"
BASE_PREFIX = "telemetry/v1/"

# Dataset → raw table mapping
TABLES = {
    "devices": "raw_devices",
    "events": "raw_events",
}


def main():
    print("\n🚀 Starting ingestion pipeline...\n")

    pipeline = IngestionPipeline(
        project_id=PROJECT_ID,
        dataset_id=DATASET_ID,
        bucket_name=BUCKET_NAME,
        base_prefix=BASE_PREFIX,
    )

    for dataset_name, table_name in TABLES.items():
        print(f"\n==============================")
        print(f"Dataset: {dataset_name}")
        print(f"Target raw table: {table_name}")
        print(f"==============================")
        try:
            pipeline.run_for_dataset(dataset_name, table_name)
        except Exception as e:
            print(f"❌ Pipeline error for dataset {dataset_name}: {e}")

    print("\n🎉 Ingestion pipeline finished.")


if __name__ == "__main__":
    main()

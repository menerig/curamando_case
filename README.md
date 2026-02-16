Curamando Data Engineering Case
Objective

The goal of this case is to ingest Parquet files stored in Google Cloud Storage (GCS) into partitioned raw tables in BigQuery.

The solution focuses strictly on raw ingestion. No transformations or business logic are applied. The output is a clean, idempotent, backfill-safe raw data layer suitable for downstream analytics (e.g., daily active users).

How to Run the Solution
1️⃣ Prerequisites

Google Cloud project with BigQuery enabled

Access to the GCS bucket containing the Parquet files

A service account with:

BigQuery Data Editor

BigQuery Job User

Storage Object Viewer

Install dependencies:

pip install -r requirements.txt


Set authentication:

export GOOGLE_APPLICATION_CREDENTIALS="path/to/service-account.json"

2️⃣ Configuration

The following configuration is defined in ingestion.py:

PROJECT_ID = "curamando"
DATASET_ID = "curamando_raw"
BUCKET_NAME = "curamando-de-case"
BASE_PREFIX = "telemetry/v1/"


Update these values if running in a different environment.

3️⃣ Execute the Pipeline

Run:

python src/main.py


The pipeline will:

Discover all Parquet files in GCS.

Group files by dataset and drop_date.

Load each date batch into a temporary staging table.

Delete the existing partition for that date (if any).

Insert data into the partitioned raw table with metadata.

Clean up the staging table.

Assumptions Made

File Structure Assumption
Parquet files are stored using the pattern:

telemetry/v1/<dataset>/drop_date=YYYY-MM-DD/...


drop_date Represents Partition Key
The drop_date in the file path is assumed to be the correct partition key for the raw table.

Batch Processing Only
The pipeline assumes batch ingestion. No streaming ingestion is considered.

Schema Compatibility
All Parquet files for a dataset are assumed to share a compatible schema.

Raw Layer Scope
The case focuses only on raw ingestion. No transformations, deduplication, or modeling logic is implemented.

Design Decisions and Tradeoffs
1️⃣ Staging → Raw Pattern

Instead of loading directly into the raw table, the pipeline:

Loads into a staging table

Creates the raw table from staging schema if needed

Inserts with metadata

Why:

Ensures schema alignment

Prevents column mismatch issues

Cleaner metadata handling

Production-aligned ingestion pattern

Tradeoff:
Slightly more BigQuery jobs compared to direct append.

2️⃣ Partition-Level Idempotency

Before inserting a given drop_date, the pipeline executes:

DELETE FROM raw_table
WHERE _source_date = DATE('YYYY-MM-DD')


Why:

Makes the pipeline idempotent

Enables safe re-runs

Enables clean backfills

Tradeoff:
Small additional DML cost.

3️⃣ Partitioned Raw Tables

Raw tables are partitioned by _source_date.

Why:

Efficient querying

Lower scan costs

Standard practice for time-based ingestion

4️⃣ Metadata Columns

Each raw table includes:

Column	Purpose
_source_date	Partition key derived from file path
_ingestion_timestamp	When the load occurred
_load_id	Unique identifier per ingestion run

Why:

Auditability

Traceability

Operational debugging

5️⃣ Schema Creation via Staging

The raw table is created using:

CREATE TABLE AS
SELECT * FROM staging WHERE FALSE


This copies the schema automatically.

Why:

Prevents column mismatch errors

Handles schema evolution gracefully

Eliminates manual schema maintenance

Reflections on the Results

The final solution achieves:

✅ Correct ingestion of all Parquet files

✅ Partitioned raw tables in BigQuery

✅ Metadata enrichment

✅ Idempotent behavior

✅ Backfill support

✅ Clean staging cleanup

From an architectural standpoint, the pipeline now reflects a realistic production ingestion pattern rather than a simple script.

If extended further for production, the following improvements could be added:

Structured logging instead of print statements

Error handling per date batch

Load tracking table for file-level lineage

CI/CD integration

Configuration via environment variables

Unit testing

Overall, the solution balances clarity, correctness, and production-aligned design while remaining within the scope of the case.

Final Notes

This implementation focuses strictly on raw ingestion. Downstream modeling (e.g., daily active users) would be built on top of these partitioned raw tables.

The ingestion layer is now:

Deterministic

Re-runnable

Backfill-safe

Production-aligned
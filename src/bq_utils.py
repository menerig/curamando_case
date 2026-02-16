from google.cloud import bigquery

# ---------------------------------------------------------
# 1️⃣ Load parquet files into a staging table
# ---------------------------------------------------------
def load_parquet_to_staging(client, uris, staging_table):
    """
    Loads parquet files into a temporary staging table.
    Schema is autodetected from parquet.
    """
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        autodetect=True,
        write_disposition="WRITE_TRUNCATE",
    )

    job = client.load_table_from_uri(
        uris,
        staging_table,
        job_config=job_config,
    )

    job.result()
    return job.output_rows


# ---------------------------------------------------------
# 2️⃣ Create raw table dynamically from staging schema
# ---------------------------------------------------------
def create_raw_table_from_staging(client, staging_table, final_table):
    """
    Creates raw table using staging schema + metadata columns.
    Partitioned by _source_date.
    If table already exists, nothing happens.
    """
    query = f"""
    CREATE TABLE IF NOT EXISTS `{final_table}`
    PARTITION BY _source_date
    AS
    SELECT *,
           TIMESTAMP(NULL) AS _ingestion_timestamp,
           DATE(NULL) AS _source_date,
           CAST(NULL AS STRING) AS _load_id
    FROM `{staging_table}`
    WHERE FALSE
    """
    client.query(query).result()


# ---------------------------------------------------------
# 3️⃣ Ensure raw table has any new columns from staging
# ---------------------------------------------------------
def sync_schema(client, staging_table, final_table):
    """
    Updates the raw table schema to include any new columns in staging.
    Uses ALLOW_FIELD_ADDITION with an empty append to trigger schema update.
    """
    job_config = bigquery.QueryJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        schema_update_options=[bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION],
    )

    query = f"""
    INSERT INTO `{final_table}` (_source_date)
    SELECT DATE('1900-01-01')
    WHERE FALSE
    """
    client.query(query, job_config=job_config).result()


# ---------------------------------------------------------
# 4️⃣ Delete existing partition for idempotency
# ---------------------------------------------------------
def delete_existing_date_partition(client, final_table, source_date):
    query = f"""
    DELETE FROM `{final_table}`
    WHERE _source_date = DATE('{source_date}')
    """
    client.query(query).result()


# ---------------------------------------------------------
# 5️⃣ Insert staging data into raw table with metadata
# ---------------------------------------------------------
def insert_with_metadata(
    client,
    staging_table,
    final_table,
    source_date,
    ingestion_ts,
    load_id,
):
    # Ensure raw table has any new columns
    sync_schema(client, staging_table, final_table)

    # Get staging schema
    staging = client.get_table(staging_table)
    staging_columns = [field.name for field in staging.schema]

    # Build column list for INSERT
    metadata_columns = ["_ingestion_timestamp", "_source_date", "_load_id"]
    insert_columns = staging_columns + metadata_columns
    insert_columns_sql = ", ".join(insert_columns)
    select_columns_sql = ", ".join(staging_columns)

    query = f"""
    INSERT INTO `{final_table}` ({insert_columns_sql})
    SELECT {select_columns_sql},
           TIMESTAMP('{ingestion_ts}') AS _ingestion_timestamp,
           DATE('{source_date}') AS _source_date,
           '{load_id}' AS _load_id
    FROM `{staging_table}`
    """
    client.query(query).result()


# ---------------------------------------------------------
# 6️⃣ Drop staging table
# ---------------------------------------------------------
def drop_table(client, table_id):
    client.delete_table(table_id, not_found_ok=True)

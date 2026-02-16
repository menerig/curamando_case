from google.cloud import storage
import re
from collections import defaultdict
from datetime import datetime


def list_parquet_files(project_id, bucket_name, base_prefix, dataset_name):
    """
    Lists all Parquet files in GCS under the given prefix for a dataset,
    grouped by drop_date. If drop_date cannot be extracted from path,
    the current date is used as a fallback.
    """
    client = storage.Client(project=project_id)
    bucket = client.bucket(bucket_name)

    blobs = bucket.list_blobs(prefix=base_prefix)
    files_by_date = defaultdict(list)

    for blob in blobs:
        if blob.name.endswith(".parquet") and f"{dataset_name}/" in blob.name:
            uri = f"gs://{bucket_name}/{blob.name}"
            drop_date = extract_drop_date(uri)
            if drop_date is None:
                # fallback to today if drop_date missing
                drop_date = datetime.utcnow().strftime("%Y-%m-%d")
            files_by_date[drop_date].append(uri)

    return dict(files_by_date)  # convert to normal dict for easier printing/logging


def extract_drop_date(uri):
    """
    Extracts the drop_date from a GCS path of the form '.../drop_date=YYYY-MM-DD/...'.
    Returns None if no drop_date is found.
    """
    match = re.search(r"drop_date=(\d{4}-\d{2}-\d{2})", uri)
    if match:
        return match.group(1)
    return None

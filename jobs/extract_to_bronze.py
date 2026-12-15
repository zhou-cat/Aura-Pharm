"""Step 3: copy every dataset from its source system into the bronze layer.

    python jobs/extract_to_bronze.py                 # all datasets
    python jobs/extract_to_bronze.py plan cost       # only these

Files go to s3://warehouse/raw/<dataset>/<date_loaded>/ with no transformation.
A rerun on the same day replaces that day's files. _manifest.json is written
last, and only if the counts match, so a folder without one is incomplete.
"""
import gzip
import json
import os
import sys
import tempfile
from datetime import datetime, timezone
from itertools import chain, islice

import boto3
import psycopg
from pymongo import MongoClient

BUCKET = "warehouse"

DB_INSTANCE = "formularynetwork-db"
DB_NAME = "formularynetwork"
DB_USER = "etluser"
DB_PASSWORD = "etlpassword"
POSTGRES_TABLES = ["formulary", "cost", "plan", "geographic"]

PRESCRIBER_BUCKET = "prescriber"
PRESCRIBER_KEY = "prescribers/prescribers.csv"

DOCS_PER_FILE = 5_000

s3 = boto3.client("s3")

def log(message):
    print(f"[bronze] {message}", flush=True)

# ---------------------------------------------------------------- helpers
def clear_folder(prefix):
    """Clear's everything in a dataset's folder for today."""
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            s3.delete_object(Bucket=BUCKET, Key=obj["Key"])


def count_rows(bucket, key):
    """Counts the rows of a file in S3."""
    body = s3.get_object(Bucket=bucket, Key=key)["Body"]
    stream = gzip.GzipFile(fileobj=body) if key.endswith(".gz") else body
    lines, last = 0, b"\n"
    while chunk := stream.read(1024 * 1024):
        lines += chunk.count(b"\n")
        last = chunk
    if not last.endswith(b"\n"):
        lines += 1
    return lines - 1 if key.endswith(".csv") else lines


# ------------------------------------------- one extract per source system
# Each one writes files under prefix and returns (source_count, file_names).
def postgres_endpoint():
    db = boto3.client("rds").describe_db_instances(DBInstanceIdentifier=DB_INSTANCE)
    return db["DBInstances"][0]["Endpoint"]

def extract_postgres(prefix):
    """formulary, cost, plan and geographic as indivual csvs but in one folder."""
    endpoint = postgres_endpoint()
    total, names = 0, []
    with psycopg.connect(
        host=endpoint["Address"], port=endpoint["Port"],
        dbname=DB_NAME, user=DB_USER, password=DB_PASSWORD,
    ) as conn:
        # Reads from a "snapshot" of the database, so that any live changes to the table are not being considered
        conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        conn.read_only = True
        with conn.cursor() as cur:
            for table in POSTGRES_TABLES:
                name = f"{table}.csv"
                # Store the total rows in the database, not just each table
                total += cur.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
                # Make a temporary file to write each copied chunk to
                with tempfile.NamedTemporaryFile() as f:
                    with cur.copy(f"COPY {table} TO STDOUT WITH (FORMAT csv, HEADER true)") as copy:
                        for data in copy:
                            f.write(data)
                    f.flush()
                    # Upload CSV to S3-> raw/network/<date>/{table}.csv.
                    s3.upload_file(f.name, BUCKET, prefix + name)
                names.append(name)
    return total, names

def extract_mongo(prefix):
    collection = MongoClient(os.environ["MONGO_URI"])["pharma"]["drug_labels"]
    source_count = collection.count_documents({})
    files = []
    cursor = collection.find({}, {"_id": 0})
    while first := next(cursor, None):
        name = f"part-{len(files):05d}.jsonl.gz"
        with tempfile.NamedTemporaryFile() as f:
            with gzip.open(f, "wt", encoding="utf-8") as out:
                for doc in chain([first], islice(cursor, DOCS_PER_FILE - 1)):
                    out.write(json.dumps(doc, ensure_ascii=False) + "\n")
            f.flush()
            s3.upload_file(f.name, BUCKET, prefix + name)
        files.append(name)
    return source_count, files


def extract_prescribers(prefix):
    name = "prescribers.csv"
    source_count = count_rows(PRESCRIBER_BUCKET, PRESCRIBER_KEY)
    s3.copy_object(
        Bucket=BUCKET, Key=prefix + name,
        CopySource={"Bucket": PRESCRIBER_BUCKET, "Key": PRESCRIBER_KEY},
    )
    return source_count, [name]


# -------------------------------------------------
datasets = {
    "network": (f"RDS PostgreSQL ({DB_INSTANCE}, tables {', '.join(POSTGRES_TABLES)})",extract_postgres),
    "drug_labels": ("MongoDB (pharma.drug_labels)", extract_mongo),
    "prescribers": (f"S3 (s3://{PRESCRIBER_BUCKET}/{PRESCRIBER_KEY})", extract_prescribers),
}

def load_dataset(dataset):
    """Extract one dataset, check its counts, and write its manifest."""
    source_system, extract = datasets[dataset]
    extract_time = datetime.now(timezone.utc)
    prefix = f"raw/{dataset}/{extract_time:%Y-%m-%d}/"
    log(f"{dataset}: extracting from {source_system}")

    clear_folder(prefix)
    source_count, names = extract(prefix)

    files = [{"file": name, "row_count": count_rows(BUCKET, prefix + name)} for name in names]
    loaded_count = sum(f["row_count"] for f in files)
    if source_count == 0 or loaded_count != source_count:
        log(f"{dataset}: FAILED, source has {source_count:,} rows but S3 has {loaded_count:,}")
        return False

    manifest = {
        "dataset": dataset,
        "source_system": source_system,
        "extract_time": extract_time.isoformat(timespec="seconds"),
        "files": files,
        "source_count": source_count,
        "loaded_count": loaded_count,
    }
    s3.put_object(Bucket=BUCKET, Key=prefix + "_manifest.json",
                  Body=json.dumps(manifest, indent=2).encode())
    log(f"{dataset}: OK, {loaded_count:,} rows in {len(files)} file(s) -> s3://{BUCKET}/{prefix}")
    return True


def main():
    chosen = sys.argv[1:] or list(datasets)
    unknown = set(chosen) - set(datasets)
    if unknown:
        raise SystemExit(f"Unknown dataset(s): {', '.join(unknown)}. Choose from: {', '.join(datasets)}")

    failed = [dataset for dataset in chosen if not load_dataset(dataset)]
    if failed:
        raise SystemExit(f"[bronze] FAILED: {', '.join(failed)}")
    log(f"all {len(chosen)} dataset(s) loaded")


if __name__ == "__main__":
    main()
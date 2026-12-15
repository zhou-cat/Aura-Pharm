"""Create source systems on Floci and populate them with data from files stored in data folder.

Amazon RDS for PostgreSQL instance formularynetwork-db, database formularynetwork:
formulary,cost, and plan

Amazon S3 bucket prescriber: Upload the prescriber dataset from data/s3/MUP_DPR_RY26_P04_V10_DY24_NPIBN.csv to prescribers/prescribers.csv.
Safe to rerun: Existing RDS instances are reused, populated database tables are left unchanged, and a non-empty S3 bucket is not overwritten.
"""
import csv
import json
import os 
import time
import zipfile
from collections import defaultdict
from pathlib import Path

import boto3
import ijson
import psycopg
from botocore.exceptions import ClientError
from pymongo import MongoClient, ReplaceOne

DB_INSTANCE = "formularynetwork-db"
DB_NAME = "formularynetwork"
MASTER_USER = "postgresuser"
MASTER_PASSWORD = "postgrespw"
BUCKET = "prescriber"
MONGO_DB = "pharma" 
MONGO_BATCH_SIZE = 500 

DATA_DIR = Path(__file__).with_name("data")

POSTGRES_TABLES = {
    "formulary": ("basic drugs formulary file  20241231.txt"),
    "cost": ("beneficiary cost file  20241231.txt"),
    "plan": ("plan information  20241231.txt")
}

def log(message):
    print(f"[loadgen] {message}")


def ensure_rds_instance():
    """Create the RDS instance if needed and return its endpoint once it is available."""
    rds = boto3.client("rds")
    try:
        rds.create_db_instance(
            DBInstanceIdentifier=DB_INSTANCE,
            Engine="postgres",
            DBInstanceClass="db.t3.micro",
            AllocatedStorage=20,
            DBName=DB_NAME,
            MasterUsername=MASTER_USER,
            MasterUserPassword=MASTER_PASSWORD,
        )
        log(f"creating RDS instance {DB_INSTANCE}")
    except ClientError as e:
        if e.response["Error"]["Code"] not in ("DBInstanceAlreadyExists", "DBInstanceAlreadyExistsFault"):
            raise
        log(f"RDS instance {DB_INSTANCE} exists")

    while True:
        db = rds.describe_db_instances(DBInstanceIdentifier=DB_INSTANCE)["DBInstances"][0]
        if db["DBInstanceStatus"] == "available":
            endpoint = db["Endpoint"]
            log(f"RDS instance available at {endpoint['Address']}:{endpoint['Port']}")
            return endpoint
        time.sleep(2)


def connect(endpoint):
    """Connect as the master user, waiting for Postgres inside the instance to accept connections."""
    deadline = time.monotonic() + 120
    while True:
        try:
            return psycopg.connect(
                host=endpoint["Address"],
                port=endpoint["Port"],
                dbname=DB_NAME,
                user=MASTER_USER,
                password=MASTER_PASSWORD,
                autocommit=True,
            )
        except psycopg.OperationalError:
            if time.monotonic() > deadline:
                raise
            time.sleep(2)


def copy_file(cur, table, path, delimiter="|"):
    """Load data from a txt file into a PostgreSQL table."""
    with open(path, newline="", encoding="cp1252", errors="replace") as f:
        # First row is header
        columns = next(csv.reader(f, delimiter=delimiter))
        f.seek(0)
        stmt = (f"COPY {table} ({', '.join(columns)}) FROM STDIN "
                f"WITH (FORMAT csv, HEADER true, DELIMITER '{delimiter}')")
        # Stream the file in chunks
        with cur.copy(stmt) as copy:
            while chunk := f.read(65536):
                copy.write(chunk)


def table_count(cur, table):
    cur.execute(f"SELECT count(*) FROM {table}")
    return cur.fetchone()[0]

def populate_postgres(conn):
    """Initialize PostgreSQL tables and populate with file data."""
    with conn.cursor() as cur:
        cur.execute(Path(__file__).with_name("bootstrap.sql").read_text())
        for table, filename in POSTGRES_TABLES.items():
             # Check whether table already contains data
            if table_count(cur, table) > 0:
                log(f"{table} already populated: {table_count(cur, table):,} rows")
                continue
            copy_file(cur, table, DATA_DIR / "postgres" / filename)
            log(f"loaded {filename} into {table}: {table_count(cur, table):,} rows")


LOCAL_FILE = DATA_DIR / "s3" / "MUP_DPR_RY26_P04_V10_DY24_NPIBN.csv"
S3_KEY = "prescribers/prescribers.csv"

def populate_bucket():
    s3 = boto3.client("s3")
    try:
        s3.head_bucket(Bucket=BUCKET)
    except ClientError:
        s3.create_bucket(Bucket=BUCKET)
        log(f"created s3://{BUCKET}")
    if s3.list_objects_v2(Bucket=BUCKET, MaxKeys=1)["KeyCount"] > 0:
        log(f"s3://{BUCKET} already has objects")
    else:
        s3.upload_file(str(LOCAL_FILE), BUCKET, S3_KEY)
        log(f"uploaded s3://{BUCKET}/{S3_KEY}")
    obj = s3.get_object(Bucket=BUCKET, Key=S3_KEY)
    rows = sum(1 for _ in obj["Body"].iter_lines()) - 1  # minus header
    log(f"s3://{BUCKET}/{S3_KEY}: {obj['ContentLength']:,} bytes, {rows:,} rows")


def read_labels(zip_path):
    """Yield one drug label at a time from a zipped openFDA file."""
    with zipfile.ZipFile(zip_path) as archive:
        with archive.open(archive.namelist()[0]) as f:
            yield from ijson.items(f, "results.item", use_float=True)


def save_labels(collection, batch):
    """Insert a batch of labels, replacing any that are already stored."""
    collection.bulk_write(
        [ReplaceOne({"_id": label["id"]}, label, upsert=True) for label in batch],
        ordered=False,
    )

MONGO_DIR = DATA_DIR / "mongo"
def populate_mongo():
    files = sorted(MONGO_DIR.glob("drug-label-*.json.zip"))
    if not files:
        log(f"no drug label files in {MONGO_DIR}, skipping MongoDB")
        return

    db = MongoClient(os.environ["MONGO_URI"])[MONGO_DB]
    for path in files:
        if db.load_log.find_one({"_id": path.name}):
            log(f"{path.name} already loaded")
            continue
        batch, read = [], 0
        for label in read_labels(path):
            batch.append(label)
            read += 1
            if len(batch) == MONGO_BATCH_SIZE:
                save_labels(db.drug_labels, batch)
                batch = []
        if batch:
            save_labels(db.drug_labels, batch)
        db.load_log.insert_one({"_id": path.name, "documents_read": read})
        log(f"{path.name}: read {read} labels")

    log(f"MongoDB baseline count: {db.drug_labels.count_documents({})}")

def main():
    endpoint = ensure_rds_instance()
    with connect(endpoint) as conn:
        populate_postgres(conn)
    populate_bucket()
    populate_mongo()
    log("done")


if __name__ == "__main__":
    main()

"""Step 4: read the raw (bronze) files, set data types, clean them, and write Iceberg tables.

    spark-submit --master "local[4]" --driver-memory 2g jobs/bronze_to_silver.py

The cleaning rules live in two other files:
    clean_mongo.py   drug labels (MongoDB)
    clean_other.py   Postgres tables and prescribers (placeholder for now)

Each silver table is replaced on every run, so this is safe to run again.
"""
import json
import boto3
from pyspark.sql import SparkSession

import clean_mongo
import clean_other

BUCKET = "warehouse"
PATH = "s3a://warehouse/raw"

# ------------------------------------------------------------------ data types
# Columns are in the same order as in the raw files. Codes such as ndc and plan_id are
# STRING because an INT would lose their leading zeros. Money is DECIMAL so it stays exact.
# The drug label types are in clean_mongo.DRUG_SCHEMA.

spark = SparkSession.builder.appName("bronze-to-silver").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

#iterate thru raw folder to go thru all datasets. 
# raw = keep_newest(spark.read.schema(DRUG_SCHEMA).json("s3a://warehouse/raw/drug_labels/*/")) 

# --------------------------------------------------------------- read and write
def latest_raw(dataset):
    """Return (path, row count) of the newest raw folder that has a manifest."""
    s3 = boto3.client("s3")
    keys = [
        obj["Key"]
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=f"raw/{dataset}/")
        for obj in page.get("Contents", [])
        if obj["Key"].endswith("/_manifest.json")
    ]
    if not keys:
        raise SystemExit(f"No complete raw folder for {dataset}; run extract_to_bronze.py first")
    key = max(keys)
    manifest = json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
    return f"s3a://{BUCKET}/{key.removesuffix('_manifest.json')}", manifest["loaded_count"]


def check_count(dataset, raw, expected):
    """Stop if Spark did not read the number of rows that Step 3 saved."""
    count = raw.count()
    if count != expected:
        raise SystemExit(f"{dataset}: manifest says {expected:,} rows but Spark read {count:,}")


def read_csv(dataset):
    """Reads the CSV data."""
    path, expected = latest_raw(dataset)
    raw = spark.read.option("header", True).option("inferSchema", False).csv(path)
    check_count(dataset, raw, expected)
    return raw

def read_json():
    """Reads the JSON data."""
    path, expected = latest_raw("drug_labels")
    raw = spark.read.schema(clean_mongo.DRUG_SCHEMA).json(path)
    check_count("drug_labels", raw, expected)
    return raw


def write_silver(df, table):
    """Writes the Iceberg table, replaces the previous version."""
    df.writeTo(f"silver.{table}").using("iceberg").createOrReplace()
    print(f"[silver] {table}: {spark.table(f'silver.{table}').count():,} rows", flush=True)


# ------------------------------------------------------------------- datasets
def load_json():
    raw = read_json()
    labels = clean_mongo.keep_newest(raw)
    before, after = raw.count(), labels.count()
    print(f"[silver] drug_labels: removed {before - after:,} older label versions", flush=True)

    write_silver(clean_mongo.flatten_labels(labels), "drug_labels")
    for table, (child, unique_key) in clean_mongo.explode_labels(labels).items():
        deduped = child.dropDuplicates(unique_key)
        print(f"[silver] {table}: removed {child.count() - deduped.count():,} duplicates", flush=True)
        write_silver(deduped, table)


def load_csv():
    for dataset in CSV_SCHEMAS:
        write_silver(clean_other.clean(dataset, read_csv(dataset)), dataset)


def main():
    spark.sql("CREATE DATABASE IF NOT EXISTS silver LOCATION 's3://warehouse/silver'")
    load_json()
    load_csv()
    print("[silver] done")


if __name__ == "__main__":
    main()



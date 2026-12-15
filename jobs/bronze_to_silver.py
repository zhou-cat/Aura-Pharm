"""Step 4: read the raw (bronze) files, set data types, clean them, and write Iceberg tables.

    spark-submit --master "local[4]" --driver-memory 2g jobs/bronze_to_silver.py

The cleaning rules live in two other files:
    clean_mongo.py   drug labels (MongoDB)
    clean_csv.py   Postgres tables and prescribers

Each silver table is replaced on every run, so this is safe to run again.
"""
import json
import boto3
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

import clean_mongo
import clean_csv

BUCKET = "warehouse"

spark = SparkSession.builder.appName("bronze-to-silver").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

def latest_raw(dataset):
    """Helper function used in read_dataset
    Return (path, row count) of the newest raw folder that has a manifest.
    ex of return: (s3a://warehouse/raw/prescribers/2026-12-14/, 15000)
    """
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


def read_dataset(dataset):
    """Read raw S3 files based on dataset type."""
    path, manifest_count = latest_raw(dataset)

    if dataset in ["prescribers", "network"]:
        s3 = boto3.client("s3")
        prefix = path.replace(f"s3a://{BUCKET}/", "") #ex: s3a://warehouse/raw/prescribers/2026-12-14/ -> raw/prescribers/2026-12-14/
         # files will contain full paths like: raw/prescribers/2026-12-14/file1.csv
        files = [
            obj["Key"]
            for page in s3.get_paginator("list_objects_v2").paginate(
                Bucket=BUCKET, Prefix=prefix
            )
            for obj in page.get("Contents", [])
            if obj["Key"].endswith(".csv")
        ]

        dfs = {}
        for file in files:
            file_path = f"s3a://{BUCKET}/{file}"
            df = spark.read.option("header", True).option("inferSchema", False).csv(file_path)
            # Select necessary columns and set columns to their specified data types
            table = file.split("/")[-1].replace(".csv", "")
            df = df.select(*clean_csv.CSV_SCHEMAS[table].fieldNames())
            for field in clean_csv.CSV_SCHEMAS[table].fields:
                df = df.withColumn(field.name, F.col(field.name).cast(field.dataType))
            dfs[table] = df # for prescribers it will be prescribers : prescribers.csv
        
        # Total rows across all files
        total_count = sum(df.count() for df in dfs.values())
        # Check that no records are missing/added when Spark reads from S3
        if total_count != manifest_count:
            raise SystemExit(f"{dataset}: manifest says {manifest_count:,} rows but Spark read {total_count:,}")
        return dfs

    elif dataset == "drug_labels":
        raw = spark.read.schema(clean_mongo.DRUG_SCHEMA).json(path) #already filters out needed columns so that each file has the same columns
        count = raw.count()
        if count != manifest_count:
            raise SystemExit(f"{dataset}: manifest says {manifest_count:,} rows but Spark read {count:,}")
        return raw
    else:
        raise ValueError(f"Unknown dataset: {dataset}")


def write_silver(df, table):
    """Writes the Iceberg table, replaces the previous version."""
    df.writeTo(f"silver.{table}").using("iceberg").createOrReplace()
    print(f"[silver] {table}: {spark.table(f'silver.{table}').count():,} rows", flush=True)

# ------------------------------------------------------------------- Cleaning and writing
def load_json():
    raw = read_dataset("drug_labels")
    drop_dupes = clean_mongo.keep_newest(raw)
    before, after = raw.count(), drop_dupes.count()
    print(f"[silver] drug_labels: removed {before - after:,} older label versions", flush=True)
    for table, df in clean_mongo.clean_drugs(drop_dupes).items():
        write_silver(df, table)


def load_csv():
    network_dfs = read_dataset("network")
    prescriber_df = read_dataset("prescribers")["prescribers"]

    for table, df in network_dfs.items():
        write_silver(clean_csv.remove_duplicates(clean_csv.clean_df(df), table), table)

    prescriber_df = clean_csv.add_name_keys(clean_csv.clean_df(prescriber_df))
    write_silver(clean_csv.remove_duplicates(prescriber_df, "prescribers"), "prescribers")


def main():
    spark.sql("CREATE DATABASE IF NOT EXISTS silver LOCATION 's3://warehouse/silver'")
    load_json()
    load_csv()
    print("[silver] done")


if __name__ == "__main__":
    main()



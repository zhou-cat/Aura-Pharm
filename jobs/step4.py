"""Step 4: clean the raw (bronze) files and write them as silver Iceberg tables.

    spark-submit --master "local[4]" --driver-memory 2g jobs/clean_to_silver.py

Reads the newest complete folder under s3://warehouse/raw/<dataset>/ and replaces
each silver table, so it is safe to run again.
"""
import json

import boto3
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BUCKET = "warehouse"

# ------------------------------------------------ data types for every column
TEXT, INT, MONEY = "string", "int", "decimal(14,2)"

FORMULARY = {
    "id": INT, "formulary_id": TEXT, "formulary_version": INT, "contract_year": INT,
    "rxcui": TEXT, "ndc": TEXT, "tier_level_value": INT, "quantity_limit_yn": TEXT,
    "quantity_limit_amount": "decimal(10,2)", "quantity_limit_days": INT,
    "prior_authorization_yn": TEXT, "step_therapy_yn": TEXT,
}
PLAN = {
    "id": INT, "contract_id": TEXT, "plan_id": TEXT, "segment_id": TEXT,
    "contract_name": TEXT, "plan_name": TEXT, "formulary_id": TEXT,
    "premium": MONEY, "deductible": MONEY, "ma_region_code": TEXT,
    "pdp_region_code": TEXT, "state": TEXT, "county_code": TEXT,
    "snp": INT, "plan_suppressed_yn": TEXT,
}
GEOGRAPHIC = {
    "county_code": TEXT, "statename": TEXT, "county": TEXT, "ma_region_code": TEXT,
    "ma_region": TEXT, "pdp_region_code": TEXT, "pdp_region": TEXT,
}
COST = {
    "id": INT, "contract_id": TEXT, "plan_id": TEXT, "segment_id": TEXT,
    "coverage_level": INT, "tier": INT, "days_supply": INT,
}
for kind in ["pref", "nonpref", "mail_pref", "mail_nonpref"]:
    COST[f"cost_type_{kind}"] = INT
    for amount in ["amt", "min_amt", "max_amt"]:
        COST[f"cost_{amount}_{kind}"] = MONEY
COST.update({"tier_specialty_yn": TEXT, "ded_applies_yn": TEXT})

PRESCRIBERS = {
    "prscrbr_npi": TEXT, "prscrbr_last_org_name": TEXT, "prscrbr_first_name": TEXT,
    "prscrbr_city": TEXT, "prscrbr_state_abrvtn": TEXT, "prscrbr_state_fips": TEXT,
    "prscrbr_type": TEXT, "prscrbr_type_src": TEXT, "brnd_name": TEXT, "gnrc_name": TEXT,
    "tot_clms": INT, "tot_30day_fills": "decimal(12,1)", "tot_day_suply": INT,
    "tot_drug_cst": MONEY, "tot_benes": INT,
    "ge65_sprsn_flag": TEXT, "ge65_tot_clms": INT, "ge65_tot_30day_fills": "decimal(12,1)",
    "ge65_tot_drug_cst": MONEY, "ge65_tot_day_suply": INT,
    "ge65_bene_sprsn_flag": TEXT, "ge65_tot_benes": INT,
}

LABEL_TEXT = ["boxed_warning", "indications_and_usage", "contraindications", "drug_interactions"]
LABEL_SCHEMA = (
    "id STRING, set_id STRING, version STRING, effective_time STRING, "
    + ", ".join(f"{name} ARRAY<STRING>" for name in LABEL_TEXT)
    + """, openfda STRUCT<
        brand_name: ARRAY<STRING>, generic_name: ARRAY<STRING>, substance_name: ARRAY<STRING>,
        manufacturer_name: ARRAY<STRING>, product_type: ARRAY<STRING>, route: ARRAY<STRING>,
        rxcui: ARRAY<STRING>, package_ndc: ARRAY<STRING>, pharm_class_epc: ARRAY<STRING>>"""
)

# Codes that must keep their leading zeros, and their full length.
CODE_LENGTHS = {
    "formulary_id": 8, "ndc": 11, "plan_id": 3, "segment_id": 3, "county_code": 5,
    "ma_region_code": 2, "pdp_region_code": 2, "prscrbr_npi": 10,
}
UPPERCASE = ["contract_id", "state", "prscrbr_state_abrvtn"]

spark = SparkSession.builder.appName("clean-to-silver").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
# Stop with an error if a value does not fit its type, instead of turning it into NULL.
spark.conf.set("spark.sql.ansi.enabled", "true")
summary = []


# -------------------------------------------------------------------- helpers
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


def name_key(column):
    """Turn a drug name into a join key: 'Tamsulosin Hcl' -> 'TAMSULOSIN HYDROCHLORIDE'."""
    key = F.translate(F.upper(F.col(column)), "ÁÀÂÄÃÅÉÈÊËÍÌÎÏÓÒÔÖÕÚÙÛÜÑÇ", "AAAAAAEEEEIIIIOOOOOUUUUNC")  # accents
    key = F.regexp_replace(key, "[^A-Z0-9]+", " ")                # punctuation -> space
    key = F.regexp_replace(key, r"\bHCL\b", "HYDROCHLORIDE")      # same salt, two spellings
    key = F.regexp_replace(key, r"\b(AND|WITH)\b", " ")           # "A AND B" = "A/B"
    return F.trim(F.regexp_replace(key, " +", " "))


def read_csv(dataset, types):
    """Read a raw CSV as text, trim it, fix its codes, then apply the types."""
    path, expected = latest_raw(dataset)
    raw = spark.read.option("header", True).option("escape", '"').csv(path)
    raw = raw.toDF(*[name.lower() for name in raw.columns])
    if set(raw.columns) != set(types):
        raise SystemExit(f"{dataset}: columns do not match: {set(raw.columns) ^ set(types)}")

    columns = []
    for name, dtype in types.items():
        value = F.trim(F.col(name))
        value = F.when(value != "", value)                         # blank -> NULL
        if name in CODE_LENGTHS:
            value = F.lpad(value, CODE_LENGTHS[name], "0")
        if name in UPPERCASE:
            value = F.upper(value)
        columns.append(value.cast(dtype).alias(name))
    return raw.select(*columns), expected


def save(df, table, unique_key, raw_count=None):
    """Remove duplicates, write the Iceberg table, and record the counts."""
    before = df.count()
    if raw_count is not None and before != raw_count:
        raise SystemExit(f"{table}: manifest says {raw_count:,} rows but Spark read {before:,}")
    # Look for duplicates using only the key columns, which needs far less memory.
    if df.select(unique_key).distinct().count() < before:
        df = df.dropDuplicates(unique_key)
    df.writeTo(f"silver.{table}").using("iceberg").createOrReplace()
    after = spark.table(f"silver.{table}").count()
    print(f"[silver] {table}: {before:,} in, {before - after:,} duplicates removed, {after:,} out", flush=True)
    summary.append((table, before, before - after, after))


# ------------------------------------------------------------------- datasets
def clean_postgres_tables():
    for table, types, key in [
        ("formulary", FORMULARY, ["formulary_id", "rxcui", "ndc"]),
        ("cost", COST, ["contract_id", "plan_id", "segment_id", "coverage_level", "tier", "days_supply"]),
        ("plan", PLAN, ["contract_id", "plan_id", "segment_id", "county_code"]),
        ("geographic", GEOGRAPHIC, ["county_code"]),
    ]:
        df, raw_count = read_csv(table, types)
        save(df, table, key, raw_count)


def clean_prescribers():
    df, raw_count = read_csv("prescribers", PRESCRIBERS)
    df = df.withColumn("brand_key", name_key("brnd_name")).withColumn("generic_key", name_key("gnrc_name"))
    save(df, "prescribers", ["prscrbr_npi", "brnd_name", "gnrc_name"], raw_count)


def clean_drug_labels():
    path, raw_count = latest_raw("drug_labels")
    raw = spark.read.schema(LABEL_SCHEMA).json(path)

    # One row per label. Single-value arrays become plain columns.
    labels = raw.select(
        F.col("id").alias("label_id"),
        "set_id",
        F.col("version").cast("decimal(38,0)").alias("version"),      # a few are 21 digits long
        # A few dates have the hour attached, so keep 8 digits. One is impossible and becomes NULL.
        F.try_to_timestamp(F.substring("effective_time", 1, 8), F.lit("yyyyMMdd")).cast("date").alias("effective_date"),
        F.expr("get(openfda.manufacturer_name, 0)").alias("manufacturer_name"),
        F.expr("get(openfda.product_type, 0)").alias("product_type"),
        F.array_join("openfda.route", "; ").alias("route"),
        *[F.array_join(name, "\n").alias(name) for name in LABEL_TEXT],
        F.col("boxed_warning").isNotNull().alias("has_boxed_warning"),
    )
    # A set_id is one drug label; keep only its newest version.
    newest = (
        raw.groupBy("set_id")
        .agg(F.max(F.struct(F.substring("effective_time", 1, 8), F.col("version").cast("decimal(38,0)"), "id")).alias("m"))
        .select(F.col("m.id").alias("label_id"))
        .cache()
    )
    count = raw.count()
    if count != raw_count:
        raise SystemExit(f"drug_labels: manifest says {raw_count:,} rows but Spark read {count:,}")
    labels.join(F.broadcast(newest), "label_id", "left_semi") \
        .writeTo("silver.drug_labels").using("iceberg").createOrReplace()
    after = spark.table("silver.drug_labels").count()
    print(f"[silver] drug_labels: {count:,} in, {count - after:,} older versions removed, {after:,} out", flush=True)
    summary.append(("drug_labels", count, count - after, after))

    # Child tables: one row per value in each array.
    openfda = (
        raw.select(F.col("id").alias("label_id"), "openfda.*")
        .join(F.broadcast(newest), "label_id", "left_semi")
        .cache()
    )
    names = openfda.select("label_id", F.lit("brand").alias("name_type"), F.explode("brand_name").alias("name")) \
        .union(openfda.select("label_id", F.lit("generic"), F.explode("generic_name")))
    names = names.withColumn("name", F.trim("name")).withColumn("name_key", name_key("name"))
    save(names, "drug_label_names", ["label_id", "name_type", "name_key"])

    rxcuis = openfda.select("label_id", F.explode("rxcui").alias("rxcui")).withColumn("rxcui", F.trim("rxcui"))
    save(rxcuis, "drug_label_rxcuis", ["label_id", "rxcui"])

    # '0404-9977-20' -> '00404997720': pad each part to 5-4-2 digits, like the formulary.
    part = F.split("package_ndc", "-")
    ndcs = openfda.select("label_id", F.explode("package_ndc").alias("package_ndc")).withColumn(
        "ndc", F.concat(F.lpad(part[0], 5, "0"), F.lpad(part[1], 4, "0"), F.lpad(part[2], 2, "0")))
    save(ndcs, "drug_label_ndcs", ["label_id", "ndc"])

    for array, column, table in [
        ("substance_name", "substance", "drug_label_substances"),
        ("pharm_class_epc", "pharm_class", "drug_label_classes"),
    ]:
        child = openfda.select("label_id", F.explode(array).alias(column)).withColumn(column, F.upper(F.trim(column)))
        save(child, table, ["label_id", column])


def main():
    spark.sql("CREATE DATABASE IF NOT EXISTS silver LOCATION 's3://warehouse/silver'")
    clean_postgres_tables()
    clean_drug_labels()
    clean_prescribers()

    # Keep the counts for the report and for Step 6.
    spark.createDataFrame(summary, "table_name STRING, rows_in INT, duplicates_removed INT, rows_out INT") \
        .writeTo("silver.cleaning_summary").using("iceberg").createOrReplace()
    print("[silver] done")


if __name__ == "__main__":
    main()
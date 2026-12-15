"""Step 6: check the pipeline. Prints row counts at each layer, key checks, and 3 record traces.

    spark-submit --master "local[4]" --driver-memory 2g jobs/validate.py

Only reads tables and files; it does not change anything.
"""
import json

import boto3
from pyspark.sql import SparkSession

BUCKET = "warehouse"

spark = SparkSession.builder.appName("validate").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# The columns that should identify exactly one row in each table.
KEYS = {
    "silver.prescribers": ["Prscrbr_NPI", "Brnd_Name", "Gnrc_Name"],
    "silver.formulary": ["formulary_id", "rxcui", "ndc"],
    "silver.cost": ["contract_id", "plan_id", "segment_id", "coverage_level", "tier", "days_supply"],
    "silver.plan": ["contract_id", "plan_id", "segment_id", "county_code"],
    "silver.drugs": ["label_id"],
    "silver.drug_label_names": ["label_id", "name_type", "name_to_key"],
    "silver.drug_label_ndcs": ["label_id", "ndc"],
    "silver.drug_label_rxcuis": ["label_id", "rxcui"],
    "silver.drug_label_substances": ["label_id", "substance"],
    "gold.drug_placement": ["drug_name", "generic_name"],
    "gold.drug_alternatives": ["state", "drug_name", "alternative_drug", "generic_name", "active_ingredients"],
}

# Three drugs to follow from the source files to the gold tables.
TRACES = [("Eliquis", "ELIQUIS"), ("Atorvastatin Calcium", "ATORVASTATIN CALCIUM"), ("Synthroid", "SYNTHROID")]


def section(title):
    print(f"\n========== {title} ==========", flush=True)


def raw_counts():
    """Row counts saved by Step 3 in each bronze folder's manifest."""
    s3 = boto3.client("s3")
    counts = {}
    for dataset in ["network", "prescribers", "drug_labels"]:
        keys = [o["Key"] for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=f"raw/{dataset}/")
                for o in page.get("Contents", []) if o["Key"].endswith("/_manifest.json")]
        manifest = json.loads(s3.get_object(Bucket=BUCKET, Key=max(keys))["Body"].read())
        counts[dataset] = manifest
        files = ", ".join(f"{f['file']}={f['row_count']:,}" for f in manifest["files"][:3])
        more = " ..." if len(manifest["files"]) > 3 else ""
        print(f"raw/{dataset}: {manifest['loaded_count']:,} rows (source {manifest['source_count']:,}) [{files}{more}]")
    return counts


def layer_counts():
    for table in KEYS:
        print(f"{table}: {spark.table(table).count():,} rows", flush=True)


def key_checks():
    print(f"{'table':32} {'rows':>12} {'distinct keys':>14} {'null keys':>10}  result")
    for table, key in KEYS.items():
        cols = ", ".join(f"`{c}`" for c in key)
        nulls = " OR ".join(f"`{c}` IS NULL" for c in key)
        r = spark.sql(f"""
            SELECT count(*) AS n,
                   (SELECT count(*) FROM (SELECT DISTINCT {cols} FROM {table})) AS k,
                   count_if({nulls}) AS z
            FROM {table}""").first()
        ok = "PASS" if r.n == r.k and r.z == 0 else "CHECK"
        print(f"{table:32} {r.n:>12,} {r.k:>14,} {r.z:>10,}  {ok}", flush=True)


def traces():
    for brand, key in TRACES:
        section(f"TRACE: {brand}")
        print("silver.prescribers (all prescribers, summed):")
        spark.sql(f"""
            SELECT Brnd_Name, Gnrc_Name, brand_name AS brand_key, generic_name AS generic_key,
                   count(*) AS prescriber_rows, sum(Tot_Clms) AS claims, sum(Tot_Drug_Cst) AS cost
            FROM silver.prescribers WHERE Brnd_Name = '{brand}' GROUP BY 1, 2, 3, 4""").show(5, False)
        print("silver.drug_label_names -> silver.drugs (labels with that name):")
        spark.sql(f"""
            SELECT n.name_type, n.name_to_key, count(DISTINCT n.label_id) AS labels,
                   count(DISTINCT d.manufacturer_name) AS manufacturers
            FROM silver.drug_label_names n JOIN silver.drugs d USING (label_id)
            WHERE n.name_to_key = '{key}' GROUP BY 1, 2""").show(5, False)
        print("silver.formulary (products reached through those labels' NDCs):")
        spark.sql(f"""
            SELECT count(DISTINCT f.ndc) AS ndcs, count(DISTINCT f.formulary_id) AS formularies,
                   min(f.tier_level_value) AS lowest_tier, max(f.tier_level_value) AS highest_tier
            FROM silver.drug_label_names n JOIN silver.drug_label_ndcs x USING (label_id)
            JOIN silver.formulary f ON f.ndc = x.ndc
            WHERE n.name_to_key = '{key}'""").show(5, False)
        print("gold.drug_placement:")
        spark.sql(f"""
            SELECT drug_name, generic_name, claims, prescription_cost, plans_covering, average_tier,
                   lowest_tier, highest_tier, average_preferred_cost
            FROM gold.drug_placement WHERE drug_name = '{key}'""").show(5, False)
        print("gold.drug_alternatives (top 3 states by claims):")
        spark.sql(f"""
            SELECT state, drug_name, alternative_drug, drug_tier, alternative_tier,
                   drug_preferred_cost, alternative_preferred_cost, plans_with_alternative, drug_claims
            FROM gold.drug_alternatives WHERE drug_name = '{key}'
            ORDER BY drug_claims DESC LIMIT 3""").show(5, False)


def main():
    section("RAW (bronze manifests)")
    raw_counts()
    section("CLEAN (silver) and CURATED (gold) row counts")
    layer_counts()
    section("KEY CHECKS: unique and not null")
    key_checks()
    traces()
    print("\n[validate] done")


if __name__ == "__main__":
    main()

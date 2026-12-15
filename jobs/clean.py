import json

import boto3
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

def clean_csv(df, filename):
    # Replace empty and whitespace-only values with NULL
    for column in df.columns:
        df = df.withColumn(
            column,
            F.when(F.trim(F.col(column)) == "", None)
             .otherwise(F.col(column))
        )

    df_clean = df.select(*KEEP_COLUMNS[filename])

    return df_clean

def join_network():
    combined = formulary.join(
    plan,
    on="formulary_id",
    how="left"
)

BASE_PATH = "s3a://warehouse/raw/network/{date}"
BASE_PATH2 = "s3a://warehouse/raw/prescribers/{date}"
KEEP_COLUMNS = {
    "formulary": ["formulary_id","formulary_version", "contract_year", "rxcui", "ndc", "tier_level_value", 
                  "quantity_limit_yn", "quantity_limit_amount", "quantity_limit_days"],
    "cost": ["contract_id", "plan_id", "segment_id", "coverage_level", "tier", "days_supply", "cost_type_pref", 
             "cost_amt_pref", "cost_min_amt_pref", "cost_max_amt_pref"],
    "plan": ["contract_id", "plan_id", "segment_id", "plan_name", "formulary_id", "ma_region_code", "pdp_region_code",
             "county_code", "state"],
    "geographic": ["county_code", "county", "ma_region_code", "ma_region", "pdp_region_code", "pdp_region"],
    "prescribers": ["Prscrbr_NPI", "Prscrbr_City","Prscrbr_State_Abrvtn", "Brnd_Name", "Gnrc_Name", "Tot_Clms", 
                    "Tot_30day_Fills", "Tot_Day_Suply","Tot_Drug_Cst", "Tot_Benes"]
    }

formulary = clean_csv(formulary, "formulary")
cost = clean_csv(cost, "cost")
plan = clean_csv(plan, "plan")
geographic = clean_csv(geographic, "geographic")
prescribers = clean_csv(prescribers, "prescribers")
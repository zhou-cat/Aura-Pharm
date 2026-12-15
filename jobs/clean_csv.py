from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DecimalType
)
from pyspark.sql import functions as F
import clean_mongo

CSV_SCHEMAS = {
    "plan": StructType([
        StructField("contract_id", StringType(), True),
        StructField("plan_id", StringType(), True),
        StructField("segment_id", StringType(), True),
        StructField("plan_name", StringType(), True),
        StructField("formulary_id", StringType(), True),
        StructField("state", StringType(), True),
        StructField("county_code", StringType(), True),
    ]),

    "cost": StructType([
        StructField("contract_id", StringType(), True),
        StructField("plan_id", StringType(), True),
        StructField("segment_id", StringType(), True),
        StructField("coverage_level", IntegerType(), True),
        StructField("tier", IntegerType(), True),
        StructField("days_supply", IntegerType(), True),
        StructField("cost_type_pref", IntegerType(), True),
        StructField("cost_amt_pref", DecimalType(12, 2), True),
        StructField("cost_min_amt_pref", DecimalType(12, 2), True),
        StructField("cost_max_amt_pref", DecimalType(12, 2), True),
    ]),

    "formulary": StructType([
        StructField("formulary_id", StringType(), True),
        StructField("formulary_version", StringType(), True),
        StructField("contract_year", StringType(), True),
        StructField("rxcui", StringType(), True),
        StructField("ndc", StringType(), True),
        StructField("tier_level_value", IntegerType(), True),
        StructField("quantity_limit_yn", StringType(), True),
        StructField("quantity_limit_amount", StringType(), True),
        StructField("quantity_limit_days", StringType(), True),
    ]),

    "prescribers": StructType([
    StructField("Prscrbr_NPI", StringType(), True),
    StructField("Prscrbr_City", StringType(), True),
    StructField("Prscrbr_State_Abrvtn", StringType(), True),
    StructField("Brnd_Name", StringType(), True),
    StructField("Gnrc_Name", StringType(), True),
    StructField("Tot_Clms", IntegerType(), True),
    StructField("Tot_30day_Fills", DecimalType(12, 1), True),
    StructField("Tot_Day_Suply", IntegerType(), True),
    StructField("Tot_Drug_Cst", DecimalType(14, 2), True),
    StructField("Tot_Benes", IntegerType(), True),
])
}

def clean_df(df):
    """Replace empty strings and whitespace-only strings with NULL
    Spark handles NULLs in integer columns when parsing CSV data"""
    for column, dtype in df.dtypes:
        if dtype == "string":
            df = df.withColumn(
                column,
                F.when(F.trim(F.col(column)) == "", None)
                                  .otherwise(F.trim(F.col(column)))
            )
    return df

UNIQUE_KEYS = {
    "formulary": ["formulary_id", "rxcui", "ndc"],
    "cost": ["contract_id", "plan_id", "segment_id", "coverage_level", "tier", "days_supply"],
    "plan": ["contract_id", "plan_id", "segment_id", "county_code"],
    "prescribers": ["Prscrbr_NPI", "Brnd_Name", "Gnrc_Name"],
}


def remove_duplicates(df, table):
    """Keep one row for each value of the table's unique key."""
    return df.dropDuplicates(UNIQUE_KEYS[table])


def add_name_keys(df):
    """Prescriber drug names as join keys, cleaned the same way as the openFDA names."""
    return (df.withColumn("brand_name", clean_mongo.name_to_key("Brnd_Name"))
              .withColumn("generic_name", clean_mongo.name_to_key("Gnrc_Name")))
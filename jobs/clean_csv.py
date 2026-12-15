from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DecimalType
)
from pyspark.sql import functions as F

CSV_SCHEMAS = {
    "plan": StructType([
        StructField("contract_id", StringType(), True),
        StructField("plan_id", StringType(), True),
        StructField("segment_id", StringType(), True),
        StructField("plan_name", StringType(), True),
        StructField("formulary_id", StringType(), True),
        StructField("state", StringType(), True),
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
    StructField("Tot_30day_Fills", IntegerType(), True),
    StructField("Tot_Day_Suply", IntegerType(), True),
    StructField("Tot_Drug_Cst", IntegerType(), True),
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
                 .otherwise(F.col(column))
            )
    return df

def transform_network(dfs):
    """Join the network DataFrames into one for the Iceberg table."""
    plan_df = dfs["plan"]
    cost_df = dfs["cost"]
    formulary_df = dfs["formulary"]

    formulary_df = formulary_df.withColumnRenamed("tier_level_value", "tier")
    plan_formulary = plan_df.join(formulary_df, ["formulary_id"], "left")
    network_full = plan_formulary.join(cost_df,["contract_id", "plan_id", "segment_id", "tier"],"left",)
    return network_full

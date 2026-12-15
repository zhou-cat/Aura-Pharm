"""Step 4, MongoDB source: flatten the openFDA drug labels and split out their arrays.

step4.py imports these functions. Run this file by itself to preview the result;
the preview only prints, it does not write any tables:

    spark-submit --master "local[4]" --driver-memory 2g jobs/clean_mongo.py
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# The parts of each JSON document we keep. STRUCT = nested object, ARRAY = list.

DRUG_SCHEMA = """id STRING, set_id STRING, version STRING, effective_time STRING,
    openfda STRUCT<
        brand_name: ARRAY<STRING>, generic_name: ARRAY<STRING>, substance_name: ARRAY<STRING>,
        manufacturer_name: ARRAY<STRING>, product_type: ARRAY<STRING>,
        rxcui: ARRAY<STRING>, application_number: ARRAY<STRING>, package_ndc: ARRAY<STRING>
    >"""

def name_to_key(column):
    """Cleans drug names: 'Tamsulosin Hcl' -> 'TAMSULOSIN HYDROCHLORIDE'."""
    key = F.upper(F.col(column))
    key = F.translate(key, "ÁÀÂÄÃÅÉÈÊËÍÌÎÏÓÒÔÖÕÚÙÛÜÑÇ", "AAAAAAEEEEIIIIOOOOOUUUUNC")  # accents
    key = F.regexp_replace(key, "[^A-Z0-9]+", " ")                # punctuation -> space
    key = F.regexp_replace(key, r"\bHCL\b", "HYDROCHLORIDE")      # same salt, two spellings
    key = F.regexp_replace(key, r"\b(AND|WITH)\b", " ")           # "A AND B" = "A/B"
    return F.trim(F.regexp_replace(key, " +", " "))

def keep_newest(raw):
    """A set_id is one drug label and keep only its newest version."""
    newest = (
        raw.groupBy("set_id")
        .agg(F.max(F.struct(F.substring("effective_time", 1, 8), 
        F.expr("try_cast(version AS decimal(38,0))").alias("version"), 
        "id")).alias("m"))
        .select("m.id")
        .cache()
    )
    return raw.join(F.broadcast(newest), "id", "left_semi")


def flatten_labels(raw):
    """Parent table: one row per label, with the nested JSON turned into plain columns."""
    return raw.select(
        F.col("id").alias("label_id"),
        "set_id",
        F.array_join("openfda.brand_name", "; ").alias("brand_name"),
        F.array_join("openfda.generic_name", "; ").alias("generic_name"),
        F.expr("try_cast(version AS decimal(38,0))").alias("version"),
        F.try_to_timestamp(F.substring("effective_time", 1, 8), F.lit("yyyyMMdd")).cast("date").alias("effective_date"),
        F.expr("get(openfda.manufacturer_name, 0)").alias("manufacturer_name"),
        F.expr("get(openfda.product_type, 0)").alias("product_type"),
        F.expr("get(openfda.application_number, 0)").alias("application_number"),
        # NDA = brand, ANDA = generic, BLA = biologic (treat as brand)
        F.when(F.expr("get(openfda.application_number, 0)").startswith("ANDA"), "generic")
         .when(F.expr("get(openfda.application_number, 0)").rlike("^(NDA|BLA)"), "brand")
         .alias("brand_or_generic"),
    )


def explode_labels(raw):
    """Child tables: one row per item in each array, linked to the parent by label_id.

    Returns {table name: (DataFrame, unique key)}.
    """
    openfda = raw.select(F.col("id").alias("label_id"), "openfda.*").cache()

    def explode(array, column):
        return openfda.select("label_id", F.explode(array).alias(column)).withColumn(column, F.trim(column))

    # Brand and generic names share one table; name_type says which is which.
    brands = explode("brand_name", "name").withColumn("name_type", F.lit("brand"))
    generics = explode("generic_name", "name").withColumn("name_type", F.lit("generic"))
    names = brands.union(generics).select("label_id", "name_type", "name", name_to_key("name").alias("name_to_key"))

    substances = explode("substance_name", "substance").withColumn("substance", F.upper("substance"))

    # '0404-9977-20' -> '00404997720': pad each part to 5-4-2 digits, like the formulary.
    # F.get returns NULL instead of crashing if an NDC has fewer than 3 parts.
    part = F.split("package_ndc", "-")
    ndcs = explode("package_ndc", "package_ndc").withColumn(
        "ndc",
        F.concat(F.lpad(F.get(part, 0), 5, "0"),
                 F.lpad(F.get(part, 1), 4, "0"),
                 F.lpad(F.get(part, 2), 2, "0")),
    )

    return {
        "drug_label_names": (names, ["label_id", "name_type", "name_to_key"]),
        "drug_label_rxcuis": (explode("rxcui", "rxcui"), ["label_id", "rxcui"]),
        "drug_label_ndcs": (ndcs, ["label_id", "ndc"]),
        "drug_label_substances": (substances, ["label_id", "substance"]),
    }

def clean_drugs(raw):
    """Runs all cleaning for the drug_labels dataset. Returns {table name: DataFrame}."""
    tables = {"drugs": flatten_labels(raw)}
    for table, (child, unique_key) in explode_labels(raw).items():
        tables[table] = child.dropDuplicates(unique_key)
    return tables

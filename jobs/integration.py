from pyspark.sql import functions as F
from clean_mongo import name_to_key

network = spark.table("silver.network")
prescribers = spark.table("silver.prescriber")
drug_labels = spark.table("silver.drugs.drug_labels")     
drug_label_names  = spark.table("silver.drugs.drug_label_names")   
drug_label_rxcuis = spark.table("silver.drugs.drug_label_rxcuis")      
drug_label_ndcs = spark.table("silver.drugs.drug_label_ndcs") 
drug_label_substances = spark.table("silver.drugs.drug_label_substances")

# 1. Distinct drugs in the network (avoids multiplying every plan/cost row)
drugs = network.select("rxcui", "ndc").where("rxcui IS NOT NULL OR ndc IS NOT NULL").distinct()

# 2. Match drugs to labels on rxcui and on ndc, then combine
drug_labels = (
    drugs.join(rxcuis, "rxcui", "inner").select("rxcui", "ndc", "label_id")
    .unionByName(
        drugs.join(ndcs, "ndc", "inner").select("rxcui", "ndc", "label_id"))
    .distinct()
    .join(labels.select("label_id", "manufacturer_name", "brand_or_generic",
                        "brand_name", "generic_name"), "label_id", "left")
)

# 3. Normalize names on both sides. Generics have no brand, so fall back to the generic name
drug_labels = (drug_labels
    .withColumn("gnrc_key", name_to_key(F.col("generic_name")))
    .withColumn("brnd_key", F.coalesce(name_to_key(F.col("brand_name")), F.col("gnrc_key"))))

prescribers = (prescribers
    .withColumn("gnrc_key", name_to_key(F.col("Gnrc_Name")))
    .withColumn("brnd_key", name_to_key(F.col("Brnd_Name"))))

# 4. Join to prescribers on both name keys
drug_prescribers = drug_labels.join(prescribers, ["brnd_key", "gnrc_key"], "inner")

# 5. Add the network (plan) detail back last
result = network.join(drug_prescribers, ["rxcui", "ndc"], "left")



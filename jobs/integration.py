"""Step 5: join the silver tables into gold tables that answer the business questions.

    spark-submit --master "local[4]" --driver-memory 2g jobs/integration.py

gold.drug_placement    one row per drug               (Question 1: manufacturers and tier placement)
gold.state_switching   one row per state x brand drug (Question 2: brand on tier 4-5, generic on tier 1-2)
gold.join_summary      matched / unmatched counts for every join

How the three sources connect: prescribers only have drug NAMES, the formulary only has drug
CODES (NDC, RxCUI), and the openFDA labels have both, so the labels are the bridge.
"""
from pyspark.sql import SparkSession

# Tiers 1, 2, 3, 6, 7 have low copays in silver.cost; 4 (non-preferred) and 5 (specialty) do not.
PREFERRED = "(1, 2, 3, 6, 7)"

# Companies that appear under several names, such as "Janssen Biotech, Inc." and "Janssen Products, LP".
COMPANIES = "Allergan|Amgen|Bayer|Janssen|Merck|Novartis|Novo Nordisk|Pfizer|Takeda|Teva"

spark = SparkSession.builder.appName("integration").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")


def view(name, sql, keep=False):
    """Give a query a name, so later queries can use it like a table.
    keep=True runs it now and stores the result, so it is not worked out again each time."""
    df = spark.sql(sql)
    if keep:
        df = df.localCheckpoint()
    df.createOrReplaceTempView(name)


def save(table, sql):
    spark.sql(sql).coalesce(1).writeTo(f"gold.{table}").using("iceberg").createOrReplace()
    print(f"[gold] {table}: {spark.table(f'gold.{table}').count():,} rows", flush=True)


# ------------------------------------------------ 1. who makes each label's drug
def build_labels():
    # Merge companies that appear under several names ("Janssen Biotech", "Janssen Products").
    # Over-the-counter labels are left out, except OTC drugs approved as new drugs.
    view("labels", f"""
        SELECT label_id,
               coalesce(nullif(regexp_extract(manufacturer_name, '^({COMPANIES})', 1), ''),
                        manufacturer_name) AS manufacturer,
               application_number RLIKE '^(NDA|BLA)' AS brand_approval
        FROM silver.drugs
        WHERE product_type <> 'HUMAN OTC DRUG' OR application_number RLIKE '^(NDA|BLA)'""", keep=True)
    # A brand label was approved as a new drug AND its brand name is not based on the generic name.
    view("brand_labels", """
        SELECT l.label_id, l.manufacturer, b.name_to_key AS brand
        FROM labels l JOIN silver.drug_label_names b ON b.label_id = l.label_id AND b.name_type = 'brand'
        WHERE l.brand_approval AND NOT EXISTS (
            SELECT 1 FROM silver.drug_label_names g
            WHERE g.label_id = l.label_id AND g.name_type = 'generic'
              AND array_contains(split(g.name_to_key, ' '), split(b.name_to_key, ' ')[0]))""", keep=True)


# ------------------------------------------------ 2. prescribers -> labels, by name
def build_drugs():
    view("drug_totals", """
        SELECT brand_name AS brand_key, generic_name AS generic_key, sum(tot_clms) AS claims,
               sum(tot_drug_cst) AS cost, sum(tot_30day_fills) AS fills
        FROM silver.prescribers GROUP BY 1, 2""", keep=True)
    # First try the full name. If that fails, try the first word ("HUMIRA CF PEN" -> "HUMIRA"),
    # unless that word is part of the generic name.
    view("exact_match", """
        SELECT DISTINCT d.brand_key, d.generic_key, b.brand
        FROM drug_totals d JOIN brand_labels b ON b.brand = d.brand_key
        WHERE d.brand_key <> d.generic_key""", keep=True)
    view("brand_match", """
        SELECT * FROM exact_match
        UNION
        SELECT DISTINCT d.brand_key, d.generic_key, b.brand
        FROM drug_totals d JOIN brand_labels b ON split(b.brand, ' ')[0] = split(d.brand_key, ' ')[0]
        LEFT ANTI JOIN exact_match e ON e.brand_key = d.brand_key AND e.generic_key = d.generic_key
        WHERE length(split(d.brand_key, ' ')[0]) >= 4
          AND NOT array_contains(split(d.generic_key, ' '), split(d.brand_key, ' ')[0])""", keep=True)
    # Repackagers (such as A-S Medication Solutions) relabel other companies' brands, so a brand
    # can have labels from many companies. Plans list the maker's own package codes (NDCs), so
    # credit the company whose NDCs appear most on the formularies; label count breaks ties.
    view("makers", """
        SELECT brand_key, generic_key,
               max_by(manufacturer, struct(on_formulary, labels, manufacturer)) AS manufacturer
        FROM (SELECT m.brand_key, m.generic_key, b.manufacturer,
                     count(DISTINCT f.ndc) AS on_formulary, count(DISTINCT b.label_id) AS labels
              FROM brand_match m JOIN brand_labels b USING (brand)
              LEFT JOIN silver.drug_label_ndcs n ON n.label_id = b.label_id
              LEFT JOIN (SELECT DISTINCT ndc FROM silver.formulary) f ON f.ndc = n.ndc
              WHERE b.manufacturer IS NOT NULL GROUP BY 1, 2, 3)
        GROUP BY 1, 2""")
    view("generic_names", """
        SELECT DISTINCT n.name_to_key AS name_key
        FROM silver.drug_label_names n JOIN labels l USING (label_id)
        LEFT ANTI JOIN brand_labels b ON b.label_id = n.label_id""", keep=True)
    view("drugs", """
        SELECT d.*, k.manufacturer,
               CASE WHEN m.brand_key IS NOT NULL THEN 'brand'
                    WHEN d.brand_key IN (SELECT name_key FROM generic_names)
                      OR (d.generic_key IN (SELECT name_key FROM generic_names)
                          AND array_contains(split(d.generic_key, ' '), split(d.brand_key, ' ')[0])) THEN 'generic'
                    ELSE 'unmatched' END AS drug_type
        FROM drug_totals d
        LEFT JOIN (SELECT DISTINCT brand_key, generic_key FROM brand_match) m USING (brand_key, generic_key)
        LEFT JOIN makers k USING (brand_key, generic_key)""", keep=True)


# ------------------------------------------------ 3. formulary -> labels, by code
def build_products():
    view("products", "SELECT DISTINCT rxcui, ndc FROM silver.formulary", keep=True)
    # Match on NDC first, because it is the exact product. Use RXCUI only for the rest.
    view("ndc_match", """
        SELECT p.ndc, l.label_id FROM products p JOIN silver.drug_label_ndcs n USING (ndc)
        JOIN labels l USING (label_id)""", keep=True)
    view("product_labels", """
        SELECT * FROM ndc_match
        UNION
        SELECT p.ndc, l.label_id FROM products p JOIN silver.drug_label_rxcuis r USING (rxcui)
        JOIN labels l USING (label_id)
        LEFT ANTI JOIN ndc_match m ON m.ndc = p.ndc""", keep=True)
    # A product is a brand only if every label it matches is a brand label.
    view("product_types", """
        SELECT p.ndc, bool_and(b.label_id IS NOT NULL) AS is_brand
        FROM product_labels p LEFT JOIN (SELECT DISTINCT label_id FROM brand_labels) b USING (label_id)
        GROUP BY 1""", keep=True)
    view("drug_products", """
        SELECT DISTINCT m.brand_key, m.generic_key, p.ndc
        FROM brand_match m JOIN brand_labels b USING (brand) JOIN product_labels p USING (label_id)
        JOIN product_types t ON t.ndc = p.ndc AND t.is_brand
        UNION
        SELECT DISTINCT d.brand_key, d.generic_key, p.ndc
        FROM drugs d JOIN silver.drug_label_names n ON n.name_to_key IN (d.brand_key, d.generic_key)
        JOIN product_labels p USING (label_id)
        JOIN product_types t ON t.ndc = p.ndc AND NOT t.is_brand
        WHERE d.drug_type = 'generic'""", keep=True)


# ------------------------------------------------ 4. plans and their formularies
def build_plans():
    # A formulary with only one or two tiers cannot "prefer" a drug, so mark the tiered ones.
    view("formularies", """
        SELECT formulary_id, max(tier_level_value) >= 4 AS is_tiered FROM silver.formulary GROUP BY 1""", keep=True)
    # silver.plan has one row per county a plan covers; keep one row per plan.
    view("plans", """
        SELECT contract_id, plan_id, segment_id, first(plan_name) AS plan_name,
               first(formulary_id) AS formulary_id
        FROM silver.plan GROUP BY 1, 2, 3""", keep=True)
    # Plans that list a state, and use a tiered formulary.
    view("state_plans", """
        SELECT DISTINCT p.state, p.contract_id, p.plan_id, p.segment_id, p.formulary_id
        FROM silver.plan p JOIN formularies f USING (formulary_id)
        WHERE p.state IS NOT NULL AND f.is_tiered""", keep=True)
    # The best (lowest) placement of each drug on each formulary.
    view("drug_tiers", f"""
        SELECT d.brand_key, d.generic_key, f.formulary_id,
               min(f.tier_level_value) AS tier,
               bool_or(f.tier_level_value IN {PREFERRED}) AS preferred
        FROM drug_products d JOIN silver.formulary f USING (ndc) GROUP BY 1, 2, 3""", keep=True)


# ------------------------------------------------ 5. gold tables
def gold_drug_placement():
    view("tiered_plans", "SELECT p.* FROM plans p JOIN formularies f USING (formulary_id) WHERE f.is_tiered", keep=True)
    save("drug_placement", """
        WITH placement AS (
            SELECT t.brand_key, t.generic_key, count(*) AS plans_covering,
                   count_if(t.preferred) AS plans_preferred
            FROM drug_tiers t JOIN tiered_plans p USING (formulary_id) GROUP BY 1, 2)
        SELECT d.brand_key AS drug_name, d.generic_key AS generic_name, d.drug_type,
               d.manufacturer, d.claims, d.cost,
               n.total AS tiered_plans,
               p.brand_key IS NOT NULL AS on_any_formulary,
               coalesce(p.plans_covering, 0) AS plans_covering,
               coalesce(p.plans_preferred, 0) AS plans_preferred,
               round(coalesce(p.plans_preferred, 0) / n.total, 4) AS preferred_share
        FROM drugs d LEFT JOIN placement p USING (brand_key, generic_key)
        CROSS JOIN (SELECT count(*) AS total FROM tiered_plans) n""")


def gold_state_switching():
    # Same active ingredients according to openFDA (all of them, for combination drugs).
    view("label_ingredients", """
        SELECT l.label_id, array_join(array_sort(collect_set(s.substance)), ' + ') AS ingredients
        FROM labels l JOIN silver.drug_label_substances s USING (label_id) GROUP BY 1""")
    view("product_ingredients", """
        SELECT DISTINCT p.ndc, t.is_brand, i.ingredients
        FROM product_labels p JOIN label_ingredients i USING (label_id) JOIN product_types t USING (ndc)""", keep=True)
    view("generic_tiers", """
        SELECT i.ingredients, f.formulary_id, min(f.tier_level_value) AS tier
        FROM product_ingredients i JOIN silver.formulary f USING (ndc)
        WHERE NOT i.is_brand GROUP BY 1, 2""", keep=True)
    # Formularies where the brand is on tier 4-5 and its generic is on tier 1-2.
    view("switchable", """
        SELECT DISTINCT t.brand_key, t.generic_key, t.formulary_id
        FROM drug_tiers t
        JOIN drug_products d USING (brand_key, generic_key)
        JOIN product_ingredients i ON i.ndc = d.ndc AND i.is_brand
        JOIN generic_tiers g ON g.ingredients = i.ingredients AND g.formulary_id = t.formulary_id
        WHERE t.tier IN (4, 5) AND g.tier IN (1, 2)""", keep=True)
    view("state_drugs", """
        SELECT p.prscrbr_state_abrvtn AS state, d.brand_key, d.generic_key, d.drug_type, d.manufacturer,
               sum(p.tot_clms) AS claims, sum(p.tot_30day_fills) AS fills, sum(p.tot_drug_cst) AS cost
        FROM silver.prescribers p
        JOIN drugs d ON d.brand_key = p.brand_name AND d.generic_key = p.generic_name
        GROUP BY 1, 2, 3, 4, 5""", keep=True)
    save("state_switching", """
        WITH generic_price AS (
            SELECT state, generic_key, sum(cost) / sum(fills) AS price, sum(claims) AS claims
            FROM state_drugs WHERE drug_type = 'generic' GROUP BY 1, 2),
        us_generic_price AS (
            SELECT generic_key, sum(cost) / sum(fills) AS price
            FROM state_drugs WHERE drug_type = 'generic' GROUP BY 1),
        plan_counts AS (SELECT state, count(*) AS plans FROM state_plans GROUP BY 1),
        switch_counts AS (
            SELECT p.state, s.brand_key, s.generic_key, count(*) AS plans
            FROM state_plans p JOIN switchable s USING (formulary_id) GROUP BY 1, 2, 3),
        rows AS (
            SELECT b.state, b.brand_key AS brand_name, b.generic_key AS generic_name, b.manufacturer,
                   b.claims, coalesce(g.claims, 0) AS generic_claims, b.fills, b.cost,
                   n.plans AS tiered_plans, s.plans AS switchable_plans, s.plans / n.plans AS share,
                   b.cost / b.fills AS brand_price, coalesce(g.price, u.price) AS generic_price
            FROM state_drugs b
            JOIN plan_counts n USING (state)
            JOIN switch_counts s USING (state, brand_key, generic_key)
            JOIN us_generic_price u USING (generic_key)
            LEFT JOIN generic_price g USING (state, generic_key)
            WHERE b.drug_type = 'brand')
        SELECT state, brand_name, generic_name, manufacturer, claims, generic_claims, fills, cost,
               tiered_plans, switchable_plans,
               round(share, 4) AS switchable_share,
               round(brand_price, 2) AS brand_cost_per_fill,
               round(generic_price, 2) AS generic_cost_per_fill,
               round(greatest(brand_price - generic_price, 0) * fills * share, 2) AS estimated_savings
        FROM rows""")


def gold_join_summary():
    save("join_summary", """
        SELECT 'prescribers -> labels (drug name)' AS join_name, 'drugs' AS unit, count(*) AS left_rows,
               count_if(drug_type <> 'unmatched') AS matched, count_if(drug_type = 'unmatched') AS unmatched FROM drugs
        UNION ALL
        SELECT 'prescribers -> labels (drug name)', 'claims', sum(claims),
               sum(CASE WHEN drug_type <> 'unmatched' THEN claims ELSE 0 END),
               sum(CASE WHEN drug_type = 'unmatched' THEN claims ELSE 0 END) FROM drugs
        UNION ALL
        SELECT 'labels -> prescribers (drug name)', 'prescription labels with a name', count(*), count_if(hit), count_if(NOT hit)
        FROM (SELECT n.label_id, bool_or(k.name_key IS NOT NULL) AS hit
              FROM silver.drug_label_names n JOIN labels l USING (label_id)
              LEFT JOIN (SELECT brand_key AS name_key FROM drugs UNION SELECT generic_key FROM drugs) k
                ON k.name_key = n.name_to_key
              GROUP BY 1)
        UNION ALL
        SELECT 'formulary -> labels (ndc, then rxcui)', 'drug products', count(*), count(l.ndc), count(*) - count(l.ndc)
        FROM products p LEFT JOIN (SELECT DISTINCT ndc FROM product_labels) l USING (ndc)
        UNION ALL
        SELECT 'formulary -> prescribers (through labels)', 'drug products', count(*), count(d.ndc), count(*) - count(d.ndc)
        FROM products p LEFT JOIN (SELECT DISTINCT ndc FROM drug_products) d USING (ndc)
        UNION ALL
        SELECT 'prescribers -> formulary (through labels)', 'claims', sum(d.claims),
               sum(CASE WHEN t.brand_key IS NOT NULL THEN d.claims ELSE 0 END),
               sum(CASE WHEN t.brand_key IS NULL THEN d.claims ELSE 0 END)
        FROM drugs d LEFT JOIN (SELECT DISTINCT brand_key, generic_key FROM drug_products) t USING (brand_key, generic_key)
        UNION ALL
        SELECT 'plan -> formulary (formulary_id)', 'plans', count(*), count(f.formulary_id), count(*) - count(f.formulary_id)
        FROM plans p LEFT JOIN formularies f USING (formulary_id)""")


def main():
    spark.sql("CREATE DATABASE IF NOT EXISTS gold LOCATION 's3://warehouse/gold'")
    build_labels()
    build_drugs()
    build_products()
    build_plans()
    gold_drug_placement()
    gold_state_switching()
    gold_join_summary()
    print("[gold] done")


if __name__ == "__main__":
    main()

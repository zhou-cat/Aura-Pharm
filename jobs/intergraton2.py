

from pyspark.sql import SparkSession
 
spark = SparkSession.builder.appName("integration").getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
 
 
# ---------------------------------------------------------

# HELPERS

# ---------------------------------------------------------
 
def view(name, sql):

    spark.sql(sql).createOrReplaceTempView(name)
 
 
def save(name, sql):

    spark.sql(sql).coalesce(1).writeTo(

        f"gold.{name}"

    ).using("iceberg").createOrReplace()
 
    count = spark.table(f"gold.{name}").count()

    print(f"[gold] {name}: {count:,} rows", flush=True)
 
 
# ---------------------------------------------------------

# 1. CONNECT PRESCRIBER DRUG NAMES TO OPENFDA LABELS

# ---------------------------------------------------------
 
def build_drug_mapping():
 
    # Aggregate prescription activity by drug name.

    view("prescriber_drugs", """

        SELECT

            brand_name AS drug_name,

            generic_name,

            SUM(tot_clms) AS claims,

            SUM(tot_drug_cst) AS prescription_cost,

            SUM(tot_30day_fills) AS fills
 
        FROM silver.prescribers
 
        GROUP BY brand_name, generic_name

    """)
 
    # Connect prescriber names to FDA labels.

    # Either the reported drug name or generic name can match.

    view("drug_labels", """

        SELECT DISTINCT

            p.drug_name,

            p.generic_name,

            n.label_id
 
        FROM prescriber_drugs p
 
        JOIN silver.drug_label_names n

            ON n.name_to_key IN (

                p.drug_name,

                p.generic_name

            )

    """)
 
    # Get manufacturer and active ingredients for each drug.

    view("drug_mapping", """

        SELECT

            p.drug_name,

            p.generic_name,
 
            p.claims,

            p.prescription_cost,

            p.fills,
 
            ARRAY_JOIN(

                ARRAY_SORT(

                    COLLECT_SET(d.manufacturer_name)

                ),

                '; '

            ) AS manufacturers,
 
            ARRAY_JOIN(

                ARRAY_SORT(

                    COLLECT_SET(s.substance)

                ),

                ' + '

            ) AS active_ingredients
 
        FROM prescriber_drugs p
 
        LEFT JOIN drug_labels l

            ON p.drug_name = l.drug_name

           AND p.generic_name = l.generic_name
 
        LEFT JOIN silver.drugs d

            ON l.label_id = d.label_id
 
        LEFT JOIN silver.drug_label_substances s

            ON l.label_id = s.label_id
 
        GROUP BY

            p.drug_name,

            p.generic_name,

            p.claims,

            p.prescription_cost,

            p.fills

    """)
 
 
# ---------------------------------------------------------

# 2. CONNECT FORMULARY DRUG CODES TO OPENFDA LABELS

# ---------------------------------------------------------
 
def build_product_mapping():
 
    # Match formulary products to FDA labels.

    # NDC is preferred because it identifies a specific product.

    # RxCUI is used when no NDC match exists.

    view("product_labels", """

        WITH ndc_matches AS (

            SELECT DISTINCT

                f.ndc,

                n.label_id
 
            FROM silver.formulary f
 
            JOIN silver.drug_label_ndcs n

                ON f.ndc = n.ndc

        ),
 
        rxcui_matches AS (

            SELECT DISTINCT

                f.ndc,

                r.label_id
 
            FROM silver.formulary f
 
            JOIN silver.drug_label_rxcuis r

                ON f.rxcui = r.rxcui
 
            LEFT ANTI JOIN ndc_matches n

                ON f.ndc = n.ndc

        )
 
        SELECT * FROM ndc_matches
 
        UNION
 
        SELECT * FROM rxcui_matches

    """)
 
    # Connect prescriber drug names to their formulary NDCs.

    view("drug_products", """

        SELECT DISTINCT

            d.drug_name,

            d.generic_name,

            p.ndc
 
        FROM drug_mapping d
 
        JOIN drug_labels l

            ON d.drug_name = l.drug_name

           AND d.generic_name = l.generic_name
 
        JOIN product_labels p

            ON l.label_id = p.label_id

    """)
 
    # Associate each NDC with its active ingredients.

    view("product_ingredients", """

        SELECT

            p.ndc,
 
            ARRAY_JOIN(

                ARRAY_SORT(

                    COLLECT_SET(s.substance)

                ),

                ' + '

            ) AS active_ingredients
 
        FROM product_labels p
 
        JOIN silver.drug_label_substances s

            ON p.label_id = s.label_id
 
        GROUP BY p.ndc

    """)
 
 
# ---------------------------------------------------------

# 3. CONNECT PLANS, FORMULARIES, AND COSTS

# ---------------------------------------------------------
 
def build_plan_data():
 
    # One record per plan within a state.

    # County-level duplicates are removed.

    view("plans", """

        SELECT DISTINCT

            state,

            contract_id,

            plan_id,

            segment_id,

            formulary_id
 
        FROM silver.plan
 
        WHERE state IS NOT NULL

    """)
 
    # Connect each plan to its formulary drug tiers.

    view("plan_drugs", """

        SELECT DISTINCT

            p.state,

            p.contract_id,

            p.plan_id,

            p.segment_id,

            p.formulary_id,
 
            f.ndc,

            f.tier_level_value AS tier
 
        FROM plans p
 
        JOIN silver.formulary f

            ON p.formulary_id = f.formulary_id

    """)
 
    # Get preferred cost-sharing amounts.

    # Use 30-day supply so costs are comparable.

    view("plan_costs", """

        SELECT

            contract_id,

            plan_id,

            segment_id,

            tier,
 
            AVG(cost_amt_pref) AS preferred_cost,

            MIN(cost_min_amt_pref) AS minimum_cost,

            MAX(cost_max_amt_pref) AS maximum_cost
 
        FROM silver.cost
 
        WHERE days_supply = 1        -- one-month supply
        AND coverage_level = 1     -- initial coverage, the normal copay
 
        GROUP BY

            contract_id,

            plan_id,

            segment_id,

            tier

    """)
 
    # Attach costs to each drug's plan and tier.

    view("drug_plan_data", """
        SELECT
            d.state,
            d.contract_id,
            d.plan_id,
            d.segment_id,
            d.formulary_id,
            dp.drug_name,
            dp.generic_name,
            d.ndc,
            d.tier,
            c.preferred_cost,
            c.minimum_cost,
            c.maximum_cost
        FROM plan_drugs d
        JOIN drug_products dp
            ON d.ndc = dp.ndc
        LEFT JOIN plan_costs c
            ON d.contract_id = c.contract_id
           AND d.plan_id = c.plan_id
           AND d.segment_id = c.segment_id
           AND d.tier = c.tier
    """)
 
 
# ---------------------------------------------------------

# 4. BUSINESS QUESTION 1: DRUG PLACEMENT

# ---------------------------------------------------------
 
def build_drug_placement():
 
    save("drug_placement", """

        WITH placement AS (

            SELECT

                drug_name,

                generic_name,
 
                COUNT(DISTINCT STRUCT(

                    contract_id,

                    plan_id,

                    segment_id

                )) AS plans_covering,
 
                AVG(tier) AS average_tier,

                MIN(tier) AS lowest_tier,

                MAX(tier) AS highest_tier,
 
                AVG(preferred_cost) AS average_preferred_cost,

                MIN(minimum_cost) AS minimum_preferred_cost,

                MAX(maximum_cost) AS maximum_preferred_cost
 
            FROM drug_plan_data
 
            GROUP BY

                drug_name,

                generic_name

        )
 
        SELECT

            d.drug_name,

            d.generic_name,

            d.manufacturers,

            d.active_ingredients,
 
            d.claims,

            d.prescription_cost,

            d.fills,
 
            COALESCE(p.plans_covering, 0) AS plans_covering,
 
            ROUND(p.average_tier, 2) AS average_tier,

            p.lowest_tier,

            p.highest_tier,
 
            ROUND(p.average_preferred_cost, 2)

                AS average_preferred_cost,
 
            p.minimum_preferred_cost,

            p.maximum_preferred_cost
 
        FROM drug_mapping d
 
        LEFT JOIN placement p

            ON d.drug_name = p.drug_name

           AND d.generic_name = p.generic_name

    """)
 
 
# ---------------------------------------------------------

# 5. BUSINESS QUESTION 2: DRUG ALTERNATIVES

# ---------------------------------------------------------
 
def build_drug_alternatives():
 
    # Attach active ingredients to each drug's plan placement.

    view("drug_ingredient_placements", """

        SELECT DISTINCT

            p.state,

            p.contract_id,

            p.plan_id,

            p.segment_id,

            p.formulary_id,
 
            d.drug_name,

            d.generic_name,
 
            i.active_ingredients,
 
            p.tier,

            p.preferred_cost
 
        FROM drug_plan_data p
 
        JOIN drug_products d

            ON p.drug_name = d.drug_name

           AND p.generic_name = d.generic_name

           AND p.ndc = d.ndc
 
        JOIN product_ingredients i

            ON p.ndc = i.ndc

    """)
 
    # Compare drugs with matching active ingredients

    # within the same state and plan.

    view("alternative_pairs", """

        SELECT

            a.state,
 
            a.drug_name AS drug_name,

            b.drug_name AS alternative_drug,
 
            a.generic_name,

            a.active_ingredients,
 
            a.tier AS drug_tier,

            b.tier AS alternative_tier,
 
            a.preferred_cost AS drug_cost,

            b.preferred_cost AS alternative_cost,
 
            a.contract_id,

            a.plan_id,

            a.segment_id,

            a.formulary_id
 
        FROM drug_ingredient_placements a
 
        JOIN drug_ingredient_placements b

            ON a.state = b.state

           AND a.contract_id = b.contract_id

           AND a.plan_id = b.plan_id

           AND a.segment_id = b.segment_id

           AND a.formulary_id = b.formulary_id

           AND a.active_ingredients = b.active_ingredients
 
        WHERE a.drug_name <> b.drug_name
 
          AND b.tier < a.tier
 
          AND b.preferred_cost < a.preferred_cost

    """)
 
    # Aggregate opportunities by state and drug pair.

    view("alternative_summary", """

        SELECT

            state,

            drug_name,

            alternative_drug,

            generic_name,

            active_ingredients,
 
            AVG(drug_tier) AS average_drug_tier,

            AVG(alternative_tier) AS average_alternative_tier,
 
            AVG(drug_cost) AS average_drug_cost,

            AVG(alternative_cost) AS average_alternative_cost,
 
            COUNT(DISTINCT STRUCT(

                contract_id,

                plan_id,

                segment_id

            )) AS plans_with_alternative
 
        FROM alternative_pairs
 
        GROUP BY

            state,

            drug_name,

            alternative_drug,

            generic_name,

            active_ingredients

    """)
 
    # Add prescription volume for the original drug.

    save("drug_alternatives", """

        SELECT

            a.state,

            a.drug_name,

            a.alternative_drug,

            a.generic_name,

            a.active_ingredients,
 
            ROUND(a.average_drug_tier, 2) AS drug_tier,

            ROUND(a.average_alternative_tier, 2)

                AS alternative_tier,
 
            ROUND(a.average_drug_cost, 2) AS drug_preferred_cost,

            ROUND(a.average_alternative_cost, 2)

                AS alternative_preferred_cost,
 
            ROUND(

                a.average_drug_cost - a.average_alternative_cost,

                2

            ) AS preferred_cost_difference,
 
            a.plans_with_alternative,
 
            COALESCE(p.claims, 0) AS drug_claims,

            COALESCE(p.fills, 0) AS drug_fills
 
        FROM alternative_summary a
 
        LEFT JOIN (

            SELECT

                state,

                drug_name,

                generic_name,

                SUM(claims) AS claims,

                SUM(fills) AS fills
 
            FROM (

                SELECT

                    pr.prscrbr_state_abrvtn AS state,

                    pr.brand_name AS drug_name,

                    pr.generic_name,

                    SUM(pr.tot_clms) AS claims,

                    SUM(pr.tot_30day_fills) AS fills
 
                FROM silver.prescribers pr
 
                GROUP BY

                    pr.prscrbr_state_abrvtn,

                    pr.brand_name,

                    pr.generic_name

            )
 
            GROUP BY state, drug_name, generic_name

        ) p
 
            ON a.state = p.state

           AND a.drug_name = p.drug_name

           AND a.generic_name = p.generic_name

    """)
 
 
# ---------------------------------------------------------

# MAIN

# ---------------------------------------------------------
 
def report_join(name, left_table, right_table, join_condition):
 
    left_count = spark.table(left_table).count()
 
    matched_count = spark.sql(f"""
        SELECT COUNT(*)
        FROM {left_table} l
        WHERE EXISTS (
            SELECT 1
            FROM {right_table} r
            WHERE {join_condition}
        )
    """).first()[0]
 
    unmatched_count = left_count - matched_count
 
    print(f"\nJOIN: {name}")
    print(f"Total records: {left_count:,}")
    print(f"Matched: {matched_count:,}")
    print(f"Unmatched: {unmatched_count:,}")

def main():
 
    spark.sql("""

        CREATE DATABASE IF NOT EXISTS gold

        LOCATION 's3://warehouse/gold'

    """)
 
    print("[integration] Building drug mappings...")

    build_drug_mapping()
 
    print("[integration] Connecting formulary products...")

    build_product_mapping()
 
    print("[integration] Connecting plans and costs...")

    build_plan_data()
 
    print("[integration] Building drug placement...")

    build_drug_placement()
 
    print("[integration] Building drug alternatives...")

    build_drug_alternatives()
 
    print("[integration] Integration complete!")

    report_join(
    "Prescribers -> FDA labels",
    "prescriber_drugs",
    "drug_labels",
    "l.drug_name = r.drug_name AND l.generic_name = r.generic_name"
)
    report_join(
    "FDA labels -> Formulary",
    "product_labels",
    "drug_products",
    "l.ndc = r.ndc"
)
 
    report_join(
    "Plans -> Costs",
    "plans",
    "plan_costs",
    """
    l.contract_id = r.contract_id
    AND l.plan_id = r.plan_id
    AND l.segment_id = r.segment_id
    """
)
 
 
 
if __name__ == "__main__":

    main()

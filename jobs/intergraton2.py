
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("integration").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

PREFERRED_TIERS = "(1, 2, 3, 6, 7)"


def view(name, sql):
    spark.sql(sql).createOrReplaceTempView(name)


def save(name, sql):
    spark.sql(sql).coalesce(1).writeTo(
        f"gold.{name}"
    ).using("iceberg").createOrReplace()

    print(f"[gold] {name}: {spark.table(f'gold.{name}').count():,} rows")


# ---------------------------------------------------------
# 1. CONNECT DRUG NAMES TO OPENFDA LABELS
# ---------------------------------------------------------

def build_drug_mapping():

    # Identify brand labels and their manufacturers.
    view("brand_labels", """
        SELECT DISTINCT
            d.label_id,
            d.manufacturer_name AS manufacturer,
            n.name_to_key AS brand_name
        FROM silver.drugs d
        JOIN silver.drug_label_names n
            ON d.label_id = n.label_id
        WHERE n.name_type = 'brand'
          AND d.application_number RLIKE '^(NDA|BLA)'
          AND (
              d.product_type <> 'HUMAN OTC DRUG'
              OR d.application_number RLIKE '^(NDA|BLA)'
          )
    """)

    # Aggregate prescriber activity by brand and generic name.
    view("prescriber_drugs", """
        SELECT
            brand_name,
            generic_name,
            SUM(tot_clms) AS claims,
            SUM(tot_drug_cst) AS cost,
            SUM(tot_30day_fills) AS fills
        FROM silver.prescribers
        GROUP BY brand_name, generic_name
    """)

    # Match prescriber brand names to FDA brand names.
    # First try exact matches, then fall back to the first word.
    view("drug_matches", """
        SELECT DISTINCT
            p.brand_name,
            p.generic_name,
            b.brand_name AS matched_brand,
            b.manufacturer
        FROM prescriber_drugs p
        JOIN brand_labels b
            ON p.brand_name = b.brand_name
        WHERE p.brand_name <> p.generic_name

        UNION

        SELECT DISTINCT
            p.brand_name,
            p.generic_name,
            b.brand_name AS matched_brand,
            b.manufacturer
        FROM prescriber_drugs p
        JOIN brand_labels b
            ON SPLIT(p.brand_name, ' ')[0]
             = SPLIT(b.brand_name, ' ')[0]
        LEFT ANTI JOIN (
            SELECT DISTINCT brand_name, generic_name
            FROM prescriber_drugs p
            JOIN brand_labels b
                ON p.brand_name = b.brand_name
        ) exact
            ON p.brand_name = exact.brand_name
           AND p.generic_name = exact.generic_name
        WHERE LENGTH(SPLIT(p.brand_name, ' ')[0]) >= 4
          AND p.brand_name <> p.generic_name
    """)

    # Build one row per drug combination.
    view("drug_mapping", """
        SELECT
            p.brand_name,
            p.generic_name,
            p.claims,
            p.cost,
            p.fills,

            MAX(m.manufacturer) AS manufacturer,

            CASE
                WHEN COUNT(m.matched_brand) > 0 THEN 'brand'
                WHEN p.brand_name = p.generic_name THEN 'generic'
                ELSE 'unmatched'
            END AS drug_type

        FROM prescriber_drugs p
        LEFT JOIN drug_matches m
            ON p.brand_name = m.brand_name
           AND p.generic_name = m.generic_name

        GROUP BY
            p.brand_name,
            p.generic_name,
            p.claims,
            p.cost,
            p.fills
    """)


# ---------------------------------------------------------
# 2. CONNECT FORMULARY DRUG CODES TO OPENFDA LABELS
# ---------------------------------------------------------

def build_formulary_mapping():

    # Match formulary products to labels using NDC first.
    view("product_labels", """
        WITH products AS (
            SELECT DISTINCT ndc, rxcui
            FROM silver.formulary
        ),

        ndc_matches AS (
            SELECT DISTINCT
                p.ndc,
                n.label_id
            FROM products p
            JOIN silver.drug_label_ndcs n
                ON p.ndc = n.ndc
        ),

        rxcui_matches AS (
            SELECT DISTINCT
                p.ndc,
                r.label_id
            FROM products p
            JOIN silver.drug_label_rxcuis r
                ON p.rxcui = r.rxcui
            LEFT ANTI JOIN ndc_matches n
                ON p.ndc = n.ndc
        )

        SELECT * FROM ndc_matches
        UNION
        SELECT * FROM rxcui_matches
    """)

    # Identify whether each formulary product is brand or generic.
    view("product_types", """
        SELECT
            p.ndc,
            BOOL_AND(b.label_id IS NOT NULL) AS is_brand
        FROM product_labels p
        LEFT JOIN (
            SELECT DISTINCT label_id
            FROM brand_labels
        ) b
            ON p.label_id = b.label_id
        GROUP BY p.ndc
    """)

    # Connect drug names to the NDCs found in the labels.
    view("drug_products", """
        SELECT DISTINCT
            d.brand_name,
            d.generic_name,
            p.ndc
        FROM drug_mapping d
        JOIN brand_labels b
            ON d.brand_name = b.brand_name
        JOIN product_labels p
            ON b.label_id = p.label_id
        JOIN product_types t
            ON p.ndc = t.ndc
        WHERE d.drug_type = 'brand'
          AND t.is_brand

        UNION

        SELECT DISTINCT
            d.brand_name,
            d.generic_name,
            p.ndc
        FROM drug_mapping d
        JOIN silver.drug_label_names n
            ON n.name_to_key IN (
                d.brand_name,
                d.generic_name
            )
        JOIN product_labels p
            ON n.label_id = p.label_id
        JOIN product_types t
            ON p.ndc = t.ndc
        WHERE d.drug_type = 'generic'
          AND NOT t.is_brand
    """)

    # Match brand and generic products using active ingredients.
    view("product_ingredients", """
        SELECT DISTINCT
            p.ndc,
            t.is_brand,
            ARRAY_JOIN(
                ARRAY_SORT(COLLECT_SET(s.substance)),
                ' + '
            ) AS ingredients
        FROM product_labels p
        JOIN silver.drug_label_substances s
            ON p.label_id = s.label_id
        JOIN product_types t
            ON p.ndc = t.ndc
        GROUP BY p.ndc, t.is_brand
    """)


# ---------------------------------------------------------
# 3. CONNECT PRODUCTS TO PLANS AND FORMULARY TIERS
# ---------------------------------------------------------

def build_plan_data():

    # One record per plan and formulary.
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

    # Find formularies that have meaningful tier placement.
    view("tiered_formularies", """
        SELECT formulary_id
        FROM silver.formulary
        GROUP BY formulary_id
        HAVING MAX(tier_level_value) >= 4
    """)

    # Get the best (lowest) tier for each drug on each formulary.
    view("drug_tiers", f"""
        SELECT
            d.brand_name,
            d.generic_name,
            f.formulary_id,
            MIN(f.tier_level_value) AS tier,
            BOOL_OR(
                f.tier_level_value IN {PREFERRED_TIERS}
            ) AS preferred

        FROM drug_products d
        JOIN silver.formulary f
            ON d.ndc = f.ndc

        GROUP BY
            d.brand_name,
            d.generic_name,
            f.formulary_id
    """)


# ---------------------------------------------------------
# 4. BUSINESS QUESTION 1: DRUG PLACEMENT
# ---------------------------------------------------------

def build_drug_placement():

    save("drug_placement", """
        WITH placement AS (
            SELECT
                t.brand_name,
                t.generic_name,

                COUNT(DISTINCT STRUCT(
                    p.contract_id,
                    p.plan_id,
                    p.segment_id
                )) AS plans_covering,

                COUNT(DISTINCT CASE
                    WHEN t.preferred THEN STRUCT(
                        p.contract_id,
                        p.plan_id,
                        p.segment_id
                    )
                END) AS plans_preferred

            FROM drug_tiers t
            JOIN plans p
                ON t.formulary_id = p.formulary_id
            JOIN tiered_formularies f
                ON t.formulary_id = f.formulary_id

            GROUP BY
                t.brand_name,
                t.generic_name
        ),

        total_plans AS (
            SELECT COUNT(*) AS total
            FROM plans p
            JOIN tiered_formularies f
                ON p.formulary_id = f.formulary_id
        )

        SELECT
            d.brand_name AS drug_name,
            d.generic_name,
            d.drug_type,
            d.manufacturer,
            d.claims,
            d.cost,

            n.total AS tiered_plans,

            COALESCE(p.plans_covering, 0) AS plans_covering,
            COALESCE(p.plans_preferred, 0) AS plans_preferred,

            ROUND(
                COALESCE(p.plans_preferred, 0)
                / n.total,
                4
            ) AS preferred_share

        FROM drug_mapping d
        LEFT JOIN placement p
            ON d.brand_name = p.brand_name
           AND d.generic_name = p.generic_name
        CROSS JOIN total_plans n
    """)


# ---------------------------------------------------------
# 5. BUSINESS QUESTION 2: STATE-LEVEL SWITCHING
# ---------------------------------------------------------

def build_state_switching():

    # Find generic products and their lowest tier per formulary.
    view("generic_tiers", """
        SELECT
            i.ingredients,
            f.formulary_id,
            MIN(f.tier_level_value) AS tier

        FROM product_ingredients i
        JOIN silver.formulary f
            ON i.ndc = f.ndc

        WHERE NOT i.is_brand

        GROUP BY
            i.ingredients,
            f.formulary_id
    """)

    # Find formularies where brand is tier 4-5
    # and its generic equivalent is tier 1-2.
    view("switchable_drugs", """
        SELECT DISTINCT
            b.brand_name,
            b.generic_name,
            b.formulary_id

        FROM drug_tiers b

        JOIN drug_products d
            ON b.brand_name = d.brand_name
           AND b.generic_name = d.generic_name

        JOIN product_ingredients i
            ON d.ndc = i.ndc
           AND i.is_brand

        JOIN generic_tiers g
            ON i.ingredients = g.ingredients
           AND b.formulary_id = g.formulary_id

        WHERE b.tier IN (4, 5)
          AND g.tier IN (1, 2)
    """)

    # Aggregate prescribing activity by state and drug.
    view("state_drugs", """
        SELECT
            p.prscrbr_state_abrvtn AS state,
            d.brand_name,
            d.generic_name,
            d.drug_type,
            d.manufacturer,

            SUM(p.tot_clms) AS claims,
            SUM(p.tot_30day_fills) AS fills,
            SUM(p.tot_drug_cst) AS cost

        FROM silver.prescribers p
        JOIN drug_mapping d
            ON p.brand_name = d.brand_name
           AND p.generic_name = d.generic_name

        GROUP BY
            p.prscrbr_state_abrvtn,
            d.brand_name,
            d.generic_name,
            d.drug_type,
            d.manufacturer
    """)

    save("state_switching", """
        WITH generic_prices AS (
            SELECT
                state,
                generic_name,
                SUM(cost) / NULLIF(SUM(fills), 0) AS price,
                SUM(claims) AS claims

            FROM state_drugs
            WHERE drug_type = 'generic'

            GROUP BY state, generic_name
        ),

        national_generic_prices AS (
            SELECT
                generic_name,
                SUM(cost) / NULLIF(SUM(fills), 0) AS price

            FROM state_drugs
            WHERE drug_type = 'generic'

            GROUP BY generic_name
        ),

        plan_counts AS (
            SELECT
                state,
                COUNT(*) AS total_plans

            FROM plans p
            JOIN tiered_formularies f
                ON p.formulary_id = f.formulary_id

            GROUP BY state
        ),

        switch_counts AS (
            SELECT
                p.state,
                s.brand_name,
                s.generic_name,
                COUNT(*) AS switchable_plans

            FROM plans p
            JOIN tiered_formularies f
                ON p.formulary_id = f.formulary_id
            JOIN switchable_drugs s
                ON p.formulary_id = s.formulary_id

            GROUP BY
                p.state,
                s.brand_name,
                s.generic_name
        ),

        results AS (
            SELECT
                b.state,
                b.brand_name,
                b.generic_name,
                b.manufacturer,

                b.claims AS brand_claims,
                COALESCE(g.claims, 0) AS generic_claims,

                b.fills,
                b.cost AS brand_cost,

                n.total_plans,
                s.switchable_plans,

                s.switchable_plans / n.total_plans AS switchable_share,

                b.cost / NULLIF(b.fills, 0) AS brand_price,

                COALESCE(g.price, u.price) AS generic_price

            FROM state_drugs b

            JOIN plan_counts n
                ON b.state = n.state

            JOIN switch_counts s
                ON b.state = s.state
               AND b.brand_name = s.brand_name
               AND b.generic_name = s.generic_name

            JOIN national_generic_prices u
                ON b.generic_name = u.generic_name

            LEFT JOIN generic_prices g
                ON b.state = g.state
               AND b.generic_name = g.generic_name

            WHERE b.drug_type = 'brand'
        )

        SELECT
            state,
            brand_name,
            generic_name,
            manufacturer,

            brand_claims,
            generic_claims,
            fills,
            brand_cost,

            total_plans,
            switchable_plans,

            ROUND(switchable_share, 4) AS switchable_share,

            ROUND(brand_price, 2) AS brand_cost_per_fill,
            ROUND(generic_price, 2) AS generic_cost_per_fill,

            ROUND(
                GREATEST(brand_price - generic_price, 0)
                * fills
                * switchable_share,
                2
            ) AS estimated_savings

        FROM results
    """)


# ---------------------------------------------------------
# MAIN
# ---------------------------------------------------------

def main():

    spark.sql("""
        CREATE DATABASE IF NOT EXISTS gold
        LOCATION 's3://warehouse/gold'
    """)

    print("[integration] Building drug mappings...")
    build_drug_mapping()

    print("[integration] Connecting formulary products...")
    build_formulary_mapping()

    print("[integration] Connecting plans and tiers...")
    build_plan_data()

    print("[integration] Building drug placement...")
    build_drug_placement()

    print("[integration] Building state switching...")
    build_state_switching()

    print("[integration] Done!")


if __name__ == "__main__":
    main()

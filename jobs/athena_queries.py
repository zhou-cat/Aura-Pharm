"""Step 7: save the business-question queries in Athena and run them.

    docker exec project-spark-iceberg python jobs/athena_queries.py

The gold tables are already registered in the Glue Data Catalog (Spark writes them through
Glue's Iceberg REST catalog), so Athena can query them directly. Each query is saved as an
Athena named query (replaced if it already exists), then run, and its results are printed.
"""
import time

import boto3

OUTPUT = "s3://warehouse/athena-results/"

QUERIES = {
    "q1_top_drugs_by_cost": (
        "Q1: the 10 drugs with the highest Medicare spending, how widely they are covered, "
        "their average tier, and what patients pay",
        """
        SELECT drug_name, generic_name, claims,
               ROUND(prescription_cost / 1e9, 2) AS cost_billions,
               plans_covering, average_tier, average_preferred_cost
        FROM gold.drug_placement
        ORDER BY prescription_cost DESC
        LIMIT 10"""),
    "q1_placement_by_tier": (
        "Q1: drugs and claims grouped by average tier, with average patient cost",
        """
        SELECT CASE WHEN plans_covering = 0 THEN 'not on any formulary'
                    WHEN average_tier < 2.5 THEN 'tier 1-2 (preferred)'
                    WHEN average_tier < 3.5 THEN 'tier 3'
                    ELSE 'tier 4+ (non-preferred / specialty)' END AS placement,
               COUNT(*) AS drugs,
               SUM(claims) AS claims,
               ROUND(AVG(average_preferred_cost), 2) AS avg_patient_cost
        FROM gold.drug_placement
        GROUP BY 1
        ORDER BY 1"""),
    "q2_top_switch_opportunities": (
        "Q2: the 10 state/drug pairs where a same-ingredient alternative would save patients "
        "the most (cost difference x 30-day fills)",
        """
        SELECT state, drug_name, alternative_drug, drug_tier, alternative_tier,
               drug_preferred_cost, alternative_preferred_cost, drug_fills,
               ROUND(preferred_cost_difference * drug_fills, 0) AS patient_savings
        FROM gold.drug_alternatives
        ORDER BY patient_savings DESC
        LIMIT 10"""),
    "q2_states_with_most_savings": (
        "Q2: states ranked by patient savings if each drug switched to its best alternative",
        """
        WITH best AS (
            SELECT state, drug_name, MAX(preferred_cost_difference * drug_fills) AS savings
            FROM gold.drug_alternatives
            GROUP BY state, drug_name)
        SELECT state, COUNT(*) AS drugs_with_alternative, ROUND(SUM(savings), 0) AS patient_savings
        FROM best
        GROUP BY state
        ORDER BY patient_savings DESC
        LIMIT 10"""),
}

athena = boto3.client("athena")


def save_query(name, description, sql):
    """Save the query in Athena, replacing an older copy with the same name."""
    for query_id in athena.list_named_queries().get("NamedQueryIds", []):
        if athena.get_named_query(NamedQueryId=query_id)["NamedQuery"]["Name"] == name:
            athena.delete_named_query(NamedQueryId=query_id)
    athena.create_named_query(Name=name, Description=description, Database="gold", QueryString=sql)


def run_query(sql):
    """Run the query and return its rows, header first."""
    query_id = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": "gold"},
        ResultConfiguration={"OutputLocation": OUTPUT},
    )["QueryExecutionId"]
    while True:
        status = athena.get_query_execution(QueryExecutionId=query_id)["QueryExecution"]["Status"]
        if status["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(1)
    if status["State"] != "SUCCEEDED":
        raise SystemExit(f"Query failed: {status.get('StateChangeReason')}")
    rows = athena.get_query_results(QueryExecutionId=query_id)["ResultSet"]["Rows"]
    return [[cell.get("VarCharValue", "") for cell in row["Data"]] for row in rows]


def print_table(rows):
    widths = [max(len(row[i]) for row in rows) for i in range(len(rows[0]))]
    for n, row in enumerate(rows):
        print("  ".join(value.ljust(width) for value, width in zip(row, widths)))
        if n == 0:
            print("  ".join("-" * width for width in widths))


def main():
    for name, (description, sql) in QUERIES.items():
        save_query(name, description, sql)
        print(f"\n=== {name} (saved in Athena) ===\n{description}\n")
        print_table(run_query(sql))
    print(f"\n[athena] {len(QUERIES)} named queries saved and run")


if __name__ == "__main__":
    main()

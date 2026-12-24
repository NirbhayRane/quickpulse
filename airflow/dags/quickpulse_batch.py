import os
from datetime import timedelta

from airflow.sdk import DAG, TaskGroup
from airflow.providers.amazon.aws.operators.lambda_function import LambdaInvokeFunctionOperator
from airflow.providers.common.sql.operators.sql import SQLCheckOperator, SQLExecuteQueryOperator
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator

# Databricks workspace folder that holds the notebooks, set in airflow/.env
NOTEBOOKS = os.environ["QUICKPULSE_NOTEBOOK_ROOT"]


def notebook(path):
    name = path.split("/")[-1]
    return DatabricksSubmitRunOperator(
        task_id=name,
        databricks_conn_id="databricks_default",
        json={
            "run_name": name,
            "tasks": [{"task_key": name, "notebook_task": {"notebook_path": f"{NOTEBOOKS}/{path}"}}],
        },
    )


# Gold tables loaded into Snowflake must hold the same rows as the staging files
STAGE = "@quickpulse.gold.staging_stage"
FILES = "(FILE_FORMAT => 'quickpulse.gold.parquet_ff', PATTERN => '.*[.]parquet')"
TABLES = {
    "dimensions": ["dim_customer", "dim_product", "dim_store", "dim_delivery_partner", "dim_date"],
    "fact": ["fact_orders", "fact_order_items", "fact_feedback", "fact_inventory",
             "fact_inventory_monthly", "fact_marketing"],
}
LOAD_CHECK = "SELECT " + ",\n".join(
    f"(SELECT COUNT(*) FROM {STAGE}/{folder}/{t}/ {FILES}) = (SELECT COUNT(*) FROM quickpulse.gold.{t})"
    for folder, tables in TABLES.items()
    for t in tables
)


with DAG(
    dag_id="quickpulse_batch",
    description="Phase A: CSV files to KPI views",
    schedule=None,
    catchup=False,
    max_active_tasks=2,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
        "execution_timeout": timedelta(minutes=20),
    },
    template_searchpath="/opt/airflow/sql",
    tags=["quickpulse"],
) as dag:

    ingest = LambdaInvokeFunctionOperator(
        task_id="lambda_ingest",
        function_name="quickpulse-ingest",
        aws_conn_id="aws_default",
        region_name="ap-south-1",
    )

    with TaskGroup("silver"):
        customers = notebook("silver/historical/clean_customers")
        products = notebook("silver/historical/clean_products")
        orders = notebook("silver/historical/clean_orders")
        order_items = notebook("silver/historical/clean_order_items")
        delivery = notebook("silver/historical/clean_delivery_performance")
        feedback = notebook("silver/historical/clean_customer_feedback")
        inventory = notebook("silver/historical/clean_inventory")
        inventory_monthly = notebook("silver/historical/clean_inventory_monthly")
        marketing = notebook("silver/historical/clean_marketing_performance")

    recovery = notebook("quarantine/historical/recover_quarantine")

    with TaskGroup("dimensions") as dimensions:
        [notebook(f"gold/dimensions/{t}") for t in TABLES["dimensions"]]

    with TaskGroup("facts") as facts:
        [notebook(f"gold/fact/{t}") for t in TABLES["fact"]]

    check_layers = notebook("checks/check_counts")

    load_gold = SQLExecuteQueryOperator(
        task_id="load_gold", conn_id="snowflake_default",
        sql="gold_load.sql", split_statements=True,
    )
    kpi_views = SQLExecuteQueryOperator(
        task_id="kpi_views", conn_id="snowflake_default",
        sql="kpi_views.sql", split_statements=True,
    )
    check_load = SQLCheckOperator(
        task_id="check_load", conn_id="snowflake_default", sql=LOAD_CHECK,
    )

    # Order of the pipeline
    ingest >> [customers, products, marketing]
    [customers, products] >> orders
    orders >> [order_items, delivery, feedback]
    products >> [inventory, inventory_monthly]

    [customers, products, order_items, delivery, feedback] >> recovery
    [recovery, inventory, inventory_monthly, marketing] >> dimensions
    dimensions >> facts >> check_layers >> load_gold >> kpi_views >> check_load

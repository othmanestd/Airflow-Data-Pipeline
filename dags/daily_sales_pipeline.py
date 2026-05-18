"""
Daily Sales Pipeline DAG
Extracts raw sales, validates, transforms, loads summaries, sends notification.
Schedule: Daily at 06:00 UTC
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup
import logging

logger = logging.getLogger(__name__)


default_args = {
    "owner": "othmane",
    "depends_on_past": False,
    "email_on_failure": True,
    "email": ["othmanesadiki6114@gmail.com"],
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=1),
}


def check_source_data(**context):
    """Validate that source data exists for the execution date."""
    ds = context["ds"]
    hook = PostgresHook(postgres_conn_id="source_db")
    result = hook.get_first(f"SELECT COUNT(*) FROM raw_sales WHERE sale_date = '{ds}'")
    row_count = result[0] if result else 0
    logger.info(f"Source rows for {ds}: {row_count}")

    if row_count == 0:
        return "skip_pipeline"
    context["ti"].xcom_push(key="source_row_count", value=row_count)
    return "extract"


def extract_to_csv(**context):
    """Extract daily sales to CSV for Spark processing."""
    ds = context["ds"]
    hook = PostgresHook(postgres_conn_id="source_db")
    df = hook.get_pandas_df(
        f"SELECT * FROM raw_sales WHERE sale_date = '{ds}'"
    )
    output_path = f"/opt/airflow/data/extract/{ds}/sales.csv"
    import os
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    df.to_csv(output_path, index=False)
    logger.info(f"Extracted {len(df)} rows to {output_path}")
    return output_path


def quality_check(**context):
    """Run data quality checks on extracted data."""
    ds = context["ds"]
    hook = PostgresHook(postgres_conn_id="source_db")

    checks = {
        "null_sale_id": "SELECT COUNT(*) FROM raw_sales WHERE sale_date = '{ds}' AND sale_id IS NULL",
        "negative_amount": "SELECT COUNT(*) FROM raw_sales WHERE sale_date = '{ds}' AND total_amount < 0",
        "future_dates": "SELECT COUNT(*) FROM raw_sales WHERE sale_date > CURRENT_DATE",
    }

    failures = []
    for check_name, query in checks.items():
        result = hook.get_first(query.format(ds=ds))
        count = result[0] if result else 0
        if count > 0:
            failures.append(f"{check_name}: {count} issues")
            logger.warning(f"DQ FAIL: {check_name} = {count}")
        else:
            logger.info(f"DQ PASS: {check_name}")

    if failures:
        logger.error(f"DQ failures: {failures}")
    context["ti"].xcom_push(key="dq_results", value={"failures": failures, "status": "FAIL" if failures else "PASS"})


def send_notification(**context):
    """Send pipeline completion notification."""
    ds = context["ds"]
    source_count = context["ti"].xcom_pull(key="source_row_count", task_ids="check_source") or 0
    dq = context["ti"].xcom_pull(key="dq_results", task_ids="quality_check") or {}
    logger.info(
        f"Pipeline completed for {ds}: "
        f"{source_count} source rows, "
        f"DQ status: {dq.get('status', 'N/A')}"
    )


with DAG(
    dag_id="daily_sales_pipeline",
    default_args=default_args,
    description="Daily retail sales ETL: extract, validate, transform, load, notify",
    schedule_interval="0 6 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["sales", "etl", "daily", "production"],
    doc_md="""
    ## Daily Sales Pipeline
    Processes retail sales data from POS systems.
    - **Source:** PostgreSQL (raw_sales table)
    - **Transform:** PySpark aggregations
    - **Load:** PostgreSQL (daily_store_summary, daily_product_summary)
    - **Schedule:** Daily at 06:00 UTC
    """,
) as dag:

    check_source = BranchPythonOperator(
        task_id="check_source",
        python_callable=check_source_data,
    )

    skip_pipeline = EmptyOperator(task_id="skip_pipeline")

    with TaskGroup("extract") as extract_group:
        extract_sales = PythonOperator(
            task_id="extract_to_csv",
            python_callable=extract_to_csv,
        )
        quality_check_task = PythonOperator(
            task_id="quality_check",
            python_callable=quality_check,
        )
        extract_sales >> quality_check_task

    transform = BashOperator(
        task_id="spark_transform",
        bash_command=(
            "spark-submit --master local[2] "
            "/opt/airflow/dags/scripts/transform_sales.py "
            "--date {{ ds }} "
            "--input /opt/airflow/data/extract/{{ ds }}/sales.csv "
            "--output /opt/airflow/data/transformed/{{ ds }}/"
        ),
    )

    with TaskGroup("load") as load_group:
        load_store = PostgresOperator(
            task_id="load_store_summary",
            postgres_conn_id="analytics_db",
            sql="sql/load_daily_summary.sql",
        )
        load_product = PostgresOperator(
            task_id="load_product_summary",
            postgres_conn_id="analytics_db",
            sql="sql/load_daily_summary.sql",
        )
        [load_store, load_product]

    notify = PythonOperator(
        task_id="send_notification",
        python_callable=send_notification,
        trigger_rule="all_done",
    )

    check_source >> [extract_group, skip_pipeline]
    extract_group >> transform >> load_group >> notify

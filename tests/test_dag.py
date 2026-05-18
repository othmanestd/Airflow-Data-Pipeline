"""Tests for the daily sales pipeline DAG."""
import pytest
from datetime import datetime


def test_dag_loads_without_errors():
    """Verify DAG can be parsed without import errors."""
    from airflow.models import DagBag
    dag_bag = DagBag(dag_folder="dags/", include_examples=False)
    assert len(dag_bag.import_errors) == 0, f"DAG import errors: {dag_bag.import_errors}"


def test_dag_has_correct_schedule():
    """Verify DAG schedule is daily at 6am UTC."""
    from airflow.models import DagBag
    dag_bag = DagBag(dag_folder="dags/", include_examples=False)
    dag = dag_bag.get_dag("daily_sales_pipeline")
    assert dag is not None
    assert dag.schedule_interval == "0 6 * * *"


def test_dag_has_expected_tasks():
    """Verify all expected tasks exist."""
    from airflow.models import DagBag
    dag_bag = DagBag(dag_folder="dags/", include_examples=False)
    dag = dag_bag.get_dag("daily_sales_pipeline")
    task_ids = [t.task_id for t in dag.tasks]
    expected = ["check_source", "spark_transform", "send_notification", "skip_pipeline"]
    for task in expected:
        assert task in task_ids, f"Missing task: {task}"


def test_dag_default_args():
    """Verify default args are set correctly."""
    from airflow.models import DagBag
    dag_bag = DagBag(dag_folder="dags/", include_examples=False)
    dag = dag_bag.get_dag("daily_sales_pipeline")
    assert dag.default_args["owner"] == "othmane"
    assert dag.default_args["retries"] == 2


def test_spark_transform_functions():
    """Test Spark transformation logic independently."""
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import col

    spark = SparkSession.builder.master("local[1]").appName("test").getOrCreate()
    data = [
        ("2024-01-01", "ST001", "Store A", "SKU001", "Shoes", 2, 100.0, 200.0, "online", "credit_card", "C001"),
        ("2024-01-01", "ST001", "Store A", "SKU002", "Jacket", 1, 50.0, 50.0, "in_store", "cash", "C002"),
        ("2024-01-01", "ST002", "Store B", "SKU001", "Shoes", 3, 100.0, 300.0, "online", "debit_card", "C003"),
    ]
    columns = ["sale_date", "store_id", "store_name", "product_id", "product_name",
               "quantity", "unit_price", "total_amount", "channel", "payment_method", "customer_id"]
    df = spark.createDataFrame(data, columns)

    from dags.scripts.transform_sales import transform_store_summary, transform_product_summary

    store = transform_store_summary(df)
    assert store.count() == 2

    st001 = store.filter(col("store_id") == "ST001").collect()[0]
    assert st001["total_revenue"] == 250.0
    assert st001["transaction_count"] == 2

    products = transform_product_summary(df)
    assert products.count() == 2
    spark.stop()

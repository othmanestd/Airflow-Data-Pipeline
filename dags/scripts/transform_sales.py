"""
PySpark transformation script called by Airflow BashOperator.
Aggregates daily sales into store and product summaries.
"""
import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, sum as spark_sum, avg, count, countDistinct,
    round as spark_round, when, max as spark_max
)


def create_spark_session():
    return (
        SparkSession.builder
        .appName("DailySalesTransform")
        .master("local[2]")
        .getOrCreate()
    )


def transform_store_summary(df):
    """Aggregate sales by store."""
    return (
        df.groupBy("sale_date", "store_id", "store_name")
        .agg(
            spark_round(spark_sum("total_amount"), 2).alias("total_revenue"),
            count("*").alias("transaction_count"),
            countDistinct("customer_id").alias("unique_customers"),
            spark_round(avg("total_amount"), 2).alias("avg_basket_size"),
            spark_round(
                100.0 * spark_sum(when(col("channel") == "online", 1).otherwise(0)) / count("*"), 1
            ).alias("online_pct"),
        )
    )


def transform_product_summary(df):
    """Aggregate sales by product."""
    return (
        df.groupBy("sale_date", "product_id", "product_name", "category")
        .agg(
            spark_sum("quantity").alias("units_sold"),
            spark_round(spark_sum("total_amount"), 2).alias("revenue"),
            spark_round(avg("unit_price"), 2).alias("avg_price"),
            countDistinct("customer_id").alias("unique_buyers"),
        )
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()

    spark = create_spark_session()

    df = spark.read.csv(args.input, header=True, inferSchema=True)
    print(f"Loaded {df.count()} rows for {args.date}")

    store_summary = transform_store_summary(df)
    store_summary.coalesce(1).write.mode("overwrite").csv(
        f"{args.output}/store_summary", header=True
    )
    print(f"Store summary: {store_summary.count()} rows")

    product_summary = transform_product_summary(df)
    product_summary.coalesce(1).write.mode("overwrite").csv(
        f"{args.output}/product_summary", header=True
    )
    print(f"Product summary: {product_summary.count()} rows")

    spark.stop()


if __name__ == "__main__":
    main()

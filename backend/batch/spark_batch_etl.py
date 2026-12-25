"""PySpark Bronze -> Silver -> Gold Batch ETL Job (for Spark cluster submission)."""
from __future__ import annotations

import os


def run_spark_batch() -> None:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    data_root = os.getenv("LAKEHOUSE_DIR", "/app/data/lakehouse")
    spark = SparkSession.builder.appName("QuickCart-BatchETL").getOrCreate()

    bronze_orders = spark.read.parquet(f"{data_root}/bronze/order_events")
    silver_orders = (
        bronze_orders.withColumn("event_ts", F.to_timestamp("timestamp"))
        .withColumn("date", F.to_date("event_ts"))
        .withColumn("hour", F.hour("event_ts"))
        .withColumn("sla_met", (F.col("status") == "delivered") & (F.col("elapsed_min") <= 10.0))
        .dropDuplicates(["order_id"])
    )
    silver_orders.write.mode("overwrite").parquet(f"{data_root}/silver/orders_enriched_spark")

    gold_hourly = silver_orders.groupBy("date", "hour", "store_id").agg(
        F.count("order_id").alias("total_orders"),
        F.sum(F.when(F.col("status") == "delivered", F.col("cart_value")).otherwise(0.0)).alias("revenue_inr"),
        F.avg("elapsed_min").alias("avg_delivery_min"),
    )
    gold_hourly.write.mode("overwrite").parquet(f"{data_root}/gold/orders_revenue_hourly_spark")
    spark.stop()


if __name__ == "__main__":
    run_spark_batch()

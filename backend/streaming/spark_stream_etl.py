"""PySpark Structured Streaming job for QuickCart (for Spark + Kafka cluster execution)."""
from __future__ import annotations

import os


def run_spark_stream() -> None:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import (
        ArrayType,
        BooleanType,
        DoubleType,
        IntegerType,
        StringType,
        StructField,
        StructType,
    )

    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    bronze_base = os.getenv("BRONZE_DIR", "/app/data/lakehouse/bronze")

    spark = (
        SparkSession.builder.appName("QuickCart-StreamETL")
        .config("spark.sql.shuffle.partitions", "6")
        .getOrCreate()
    )

    order_schema = StructType(
        [
            StructField("order_id", StringType()),
            StructField("customer_id", StringType()),
            StructField("store_id", StringType()),
            StructField("cart_value", DoubleType()),
            StructField("lat", DoubleType()),
            StructField("lon", DoubleType()),
            StructField("status", StringType()),
            StructField("rerouted", BooleanType()),
            StructField("timestamp", StringType()),
            StructField(
                "items",
                ArrayType(StructType([StructField("sku", StringType()), StructField("qty", IntegerType())])),
            ),
        ]
    )

    raw_orders = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", "order_event")
        .option("startingOffsets", "latest")
        .load()
    )

    parsed_orders = (
        raw_orders.select(
            F.col("partition"),
            F.col("offset"),
            F.from_json(F.col("value").cast("string"), order_schema).alias("data"),
        )
        .select("partition", "offset", "data.*")
        .withColumn("event_ts", F.to_timestamp("timestamp"))
        .withColumn("date", F.to_date("event_ts"))
    )

    bronze_query = (
        parsed_orders.writeStream.format("parquet")
        .option("path", f"{bronze_base}/order_events")
        .option("checkpointLocation", f"{bronze_base}/_checkpoints/order_events")
        .partitionBy("date")
        .outputMode("append")
        .start()
    )

    funnel_5m = (
        parsed_orders.withWatermark("event_ts", "1 minute")
        .groupBy(F.window("event_ts", "5 minutes"), F.col("store_id"))
        .agg(
            F.count(F.when(F.col("status") == "placed", 1)).alias("placed"),
            F.count(F.when(F.col("status") == "delivered", 1)).alias("delivered"),
            F.count(F.when(F.col("status") == "cancelled", 1)).alias("cancelled"),
            F.sum(F.when(F.col("status") == "delivered", F.col("cart_value")).otherwise(0.0)).alias("revenue_inr"),
        )
    )

    funnel_query = (
        funnel_5m.writeStream.format("console")
        .outputMode("update")
        .option("truncate", "false")
        .start()
    )

    spark.streams.awaitAnyTermination()
    bronze_query.stop()
    funnel_query.stop()


if __name__ == "__main__":
    run_spark_stream()

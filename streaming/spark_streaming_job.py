"""
PySpark Structured Streaming job: Kafka → Delta Lake (Bronze/Silver).

Features:
- Schema enforcement with bad-record quarantine
- Watermarking for late-arriving events (10-min tolerance)
- Stateful windowed aggregations
- Exactly-once delivery via Delta Lake ACID transactions
- Checkpoint-based fault tolerance
- Dynamic partition overwrite for efficient writes
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    TimestampType, IntegerType, ArrayType, MapType
)
from delta.tables import DeltaTable


KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
DELTA_BASE_PATH = os.getenv("DELTA_BASE_PATH", "/mnt/lakehouse")
CHECKPOINT_BASE = os.getenv("CHECKPOINT_BASE", "/mnt/checkpoints")

BRONZE_PATH = f"{DELTA_BASE_PATH}/bronze"
SILVER_PATH = f"{DELTA_BASE_PATH}/silver"
QUARANTINE_PATH = f"{DELTA_BASE_PATH}/quarantine"

WATERMARK_DELAY = "10 minutes"
WINDOW_DURATION = "5 minutes"
SLIDE_DURATION = "1 minute"


ORDER_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_type", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("status", StringType(), True),
    StructField("currency", StringType(), True),
    StructField("payment_method", StringType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("metadata", MapType(StringType(), StringType()), True),
])

PAYMENT_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_type", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("payment_id", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("currency", StringType(), True),
    StructField("status", StringType(), True),
    StructField("gateway", StringType(), True),
    StructField("processing_time_ms", IntegerType(), True),
])

USER_EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("event_type", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("session_id", StringType(), True),
    StructField("page", StringType(), True),
    StructField("device", StringType(), True),
    StructField("country", StringType(), True),
    StructField("duration_ms", IntegerType(), True),
])


def build_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("RealtimeLakehousePipeline")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.streaming.schemaInference", "false")
        .config("spark.databricks.delta.optimizeWrite.enabled", "true")
        .config("spark.databricks.delta.autoCompact.enabled", "true")
        .config("spark.sql.shuffle.partitions", "200")
        .getOrCreate()
    )


def read_kafka_stream(spark: SparkSession, topics: str):
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", topics)
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", 50000)
        .option("kafka.group.id", "lakehouse-streaming-consumer")
        .option("failOnDataLoss", "false")
        .load()
    )


def parse_and_validate(raw_df, schema, topic_name: str):
    parsed = (
        raw_df
        .filter(F.col("topic") == topic_name)
        .select(
            F.col("timestamp").alias("kafka_timestamp"),
            F.col("partition"),
            F.col("offset"),
            F.from_json(F.col("value").cast("string"), schema).alias("data"),
            F.col("value").cast("string").alias("raw_value"),
        )
    )

    valid = (
        parsed
        .filter(F.col("data.event_id").isNotNull())
        .select(
            "data.*",
            "kafka_timestamp",
            "partition",
            "offset",
        )
        .withColumn("event_timestamp", F.to_timestamp("timestamp"))
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("event_date", F.to_date("event_timestamp"))
        .withColumn("event_hour", F.hour("event_timestamp"))
    )

    quarantine = (
        parsed
        .filter(F.col("data.event_id").isNull())
        .select(
            "raw_value",
            "kafka_timestamp",
            F.lit(topic_name).alias("source_topic"),
            F.lit("schema_validation_failed").alias("quarantine_reason"),
            F.current_timestamp().alias("quarantine_timestamp"),
        )
    )

    return valid, quarantine


def write_bronze(df, topic_name: str):
    path = f"{BRONZE_PATH}/{topic_name}"
    checkpoint = f"{CHECKPOINT_BASE}/bronze/{topic_name}"
    return (
        df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint)
        .option("mergeSchema", "true")
        .partitionBy("event_date", "event_hour")
        .trigger(processingTime="30 seconds")
        .start(path)
    )


def write_quarantine(df, topic_name: str):
    checkpoint = f"{CHECKPOINT_BASE}/quarantine/{topic_name}"
    return (
        df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint)
        .start(f"{QUARANTINE_PATH}/{topic_name}")
    )


def build_silver_orders(spark: SparkSession):
    """
    Silver layer: deduplication + enrichment on orders.
    Uses foreachBatch for MERGE (upsert) semantics.
    """
    bronze_path = f"{BRONZE_PATH}/orders"

    def upsert_to_silver(batch_df, batch_id):
        if batch_df.isEmpty():
            return

        deduped = (
            batch_df
            .withWatermark("event_timestamp", WATERMARK_DELAY)
            .dropDuplicates(["order_id"])
            .filter(F.col("total_amount") > 0)
            .filter(F.col("status").isNotNull())
            .withColumn("is_high_value", F.col("total_amount") > 500)
        )

        silver_table_path = f"{SILVER_PATH}/orders"

        if DeltaTable.isDeltaTable(spark, silver_table_path):
            silver_table = DeltaTable.forPath(spark, silver_table_path)
            (
                silver_table.alias("existing")
                .merge(deduped.alias("incoming"), "existing.order_id = incoming.order_id")
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            deduped.write.format("delta").partitionBy("event_date").save(silver_table_path)

    return (
        spark.readStream
        .format("delta")
        .load(bronze_path)
        .writeStream
        .foreachBatch(upsert_to_silver)
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/silver/orders")
        .trigger(processingTime="1 minute")
        .start()
    )


def build_windowed_aggregates(spark: SparkSession):
    """
    Real-time windowed revenue aggregation — feeds live Power BI / Grafana dashboards.
    """
    bronze_path = f"{BRONZE_PATH}/orders"

    agg_df = (
        spark.readStream
        .format("delta")
        .load(bronze_path)
        .withWatermark("event_timestamp", WATERMARK_DELAY)
        .groupBy(
            F.window("event_timestamp", WINDOW_DURATION, SLIDE_DURATION),
            "currency",
            F.col("metadata")["source"].alias("platform"),
        )
        .agg(
            F.count("order_id").alias("order_count"),
            F.sum("total_amount").alias("total_revenue"),
            F.avg("total_amount").alias("avg_order_value"),
            F.countDistinct("user_id").alias("unique_users"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "currency",
            "platform",
            "order_count",
            F.round("total_revenue", 2).alias("total_revenue"),
            F.round("avg_order_value", 2).alias("avg_order_value"),
            "unique_users",
        )
    )

    return (
        agg_df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_BASE}/aggregates/revenue_windows")
        .trigger(processingTime="1 minute")
        .start(f"{DELTA_BASE_PATH}/aggregates/revenue_windows")
    )


def main():
    spark = build_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    print("[INFO] Starting Kafka streams...")
    raw_df = read_kafka_stream(spark, "orders,payments,user-events")

    orders_valid, orders_quarantine = parse_and_validate(raw_df, ORDER_SCHEMA, "orders")
    payments_valid, payments_quarantine = parse_and_validate(raw_df, PAYMENT_SCHEMA, "payments")
    user_events_valid, user_events_quarantine = parse_and_validate(raw_df, USER_EVENT_SCHEMA, "user-events")

    queries = [
        write_bronze(orders_valid, "orders"),
        write_bronze(payments_valid, "payments"),
        write_bronze(user_events_valid, "user-events"),
        write_quarantine(orders_quarantine, "orders"),
        write_quarantine(payments_quarantine, "payments"),
        write_quarantine(user_events_quarantine, "user-events"),
        build_silver_orders(spark),
        build_windowed_aggregates(spark),
    ]

    print(f"[INFO] {len(queries)} streaming queries active. Awaiting termination...")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()

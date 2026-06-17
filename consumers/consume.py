"""
Spark Structured Streaming job. Reads the event stream off Kafka, does a
windowed rollup of revenue and event counts, and writes the results out.

Run with spark-submit or just `python consume.py` if you've got pyspark installed.
"""

import logging

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("consumer")

KAFKA_BROKERS = "localhost:9092"
TOPIC = "ecommerce.events"

EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("user_id", StringType()),
    StructField("session_id", StringType()),
    StructField("product_id", StringType()),
    StructField("amount", DoubleType()),
    StructField("ts", StringType()),
])


def get_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("ecommerce-stream-consumer")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def build_stream(spark: SparkSession):
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKERS)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed = (
        raw
        .select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"))
        .select("e.*")
        .withColumn("event_time", F.to_timestamp("ts"))
    )

    # 1-min tumbling windows. 2-min watermark so late events still get counted
    # but state doesn't grow forever.
    windowed = (
        parsed
        .withWatermark("event_time", "2 minutes")
        .groupBy(
            F.window("event_time", "1 minute"),
            "event_type",
        )
        .agg(
            F.count("*").alias("event_count"),
            F.round(F.sum("amount"), 2).alias("total_amount"),
            F.approx_count_distinct("user_id").alias("unique_users"),
        )
    )

    return windowed


def run():
    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")

    stream = build_stream(spark)

    # console sink for now so it's easy to eyeball while developing.
    # TODO: swap this for a Delta/Postgres sink once the shape settles
    query = (
        stream.writeStream
        .outputMode("update")
        .format("console")
        .option("truncate", "false")
        .trigger(processingTime="10 seconds")
        .start()
    )

    log.info("streaming started, ctrl-c to stop")
    query.awaitTermination()


if __name__ == "__main__":
    run()

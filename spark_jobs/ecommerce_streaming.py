from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
)

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "ecom-events-raw"

RAW_OUTPUT_PATH = "data/raw/ecom_events"
CURATED_OUTPUT_PATH = "data/curated/ecom_purchases"


def get_event_schema():
    return StructType(
        [
            StructField("event_type", StringType(), True),
            StructField("user_id", StringType(), True),
            StructField("session_id", StringType(), True),
            StructField("product_id", StringType(), True),
            StructField("order_id", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("price", DoubleType(), True),
            StructField("currency", StringType(), True),
            StructField("device", StringType(), True),
            StructField("country", StringType(), True),
            StructField("timestamp", StringType(), True),
        ]
    )


def main():
    spark = (
        SparkSession.builder
        .appName("EcomKafkaStreaming")
        .master("local[*]")
        # ⬇️ This line makes Spark download the Kafka connector automatically
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0",
        )
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    schema = get_event_schema()

    # 1) Read stream from Kafka
    raw_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed_df = (
        raw_df.selectExpr("CAST(value AS STRING) as json_str")
        .select(from_json(col("json_str"), schema).alias("data"))
        .select("data.*")
        .withColumn("event_ts", to_timestamp("timestamp"))
    )

    # 2) RAW sink: all events
    raw_with_date = parsed_df.withColumn("event_date", col("event_ts").cast("date"))

    raw_query = (
        raw_with_date.writeStream
        .outputMode("append")
        .format("parquet")
        .option("path", RAW_OUTPUT_PATH)
        .option("checkpointLocation", "checkpoints/raw_ecom_events")
        .partitionBy("event_date")
        .start()
    )

    # 3) CURATED sink: only purchases
    purchases_df = parsed_df.filter(col("event_type") == "purchase")

    curated_query = (
        purchases_df.writeStream
        .outputMode("append")
        .format("parquet")
        .option("path", CURATED_OUTPUT_PATH)
        .option("checkpointLocation", "checkpoints/curated_purchases")
        .start()
    )

    raw_query.awaitTermination()
    curated_query.awaitTermination()


if __name__ == "__main__":
    main()

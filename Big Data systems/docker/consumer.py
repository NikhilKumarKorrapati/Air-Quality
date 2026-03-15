#!/usr/bin/env python3
"""
Spark Streaming Consumer
Reads air quality data from Kafka and processes with Spark Structured Streaming
Stores results in Apache Cassandra
"""

import logging
import os
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    from_json, col, window, avg, min, max, count,
    to_date, hour, when, to_timestamp, expr, lit, trim, regexp_replace, length
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

# Force Java 17 for PySpark compatibility (Java 18+ breaks Subject.getSubject)
os.environ['JAVA_HOME'] = '/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home'

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Configuration
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "air-quality-measurements"
CASSANDRA_HOST = "localhost"
CASSANDRA_PORT = 9042
CASSANDRA_KEYSPACE = "air_quality_analytics"

# Schema for incoming JSON messages from Kafka
MESSAGE_SCHEMA = StructType([
    StructField("measurement_id", StringType()),
    StructField("location_id", StringType()),
    StructField("location_name", StringType()),
    StructField("measurement_utc", StringType()),
    StructField("measurement_date", StringType()),
    StructField("measurement_hour", IntegerType()),
    StructField("parameter", StringType()),
    StructField("value", DoubleType()),
    StructField("unit", StringType()),
    StructField("aqi_category", StringType()),
    StructField("city", StringType()),
    StructField("country", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("sensor_type", StringType()),
    StructField("ingestion_timestamp", StringType())
])


def _write_raw_batch(batch_df: DataFrame, batch_id: int):
    """Write a micro-batch of raw measurements to Cassandra."""
    if batch_df.rdd.isEmpty():
        return
    try:
        # Select & cast only the columns that match the Cassandra table
        out = batch_df.select(
            col("measurement_id").cast("string").alias("measurement_id"),
            col("location_id"),
            col("location_name"),
            to_timestamp("measurement_utc").alias("measurement_utc"),
            to_date("measurement_date", "yyyy-MM-dd").alias("measurement_date"),
            col("parameter"),
            col("value"),
            col("unit"),
            col("aqi_category"),
            col("city"),
            col("country"),
            col("latitude"),
            col("longitude"),
            col("sensor_type"),
            to_timestamp("ingestion_timestamp").alias("ingestion_timestamp"),
        )
        out.write \
            .format("org.apache.spark.sql.cassandra") \
            .option("keyspace", CASSANDRA_KEYSPACE) \
            .option("table", "raw_measurements") \
            .mode("append") \
            .save()
        logger.info(f"Batch {batch_id}: wrote {out.count()} rows to raw_measurements")
    except Exception as e:
        logger.error(f"Batch {batch_id}: error writing raw_measurements – {e}")


def _write_location_batch(batch_df: DataFrame, batch_id: int):
    """Write a micro-batch of location aggregates to Cassandra."""
    if batch_df.rdd.isEmpty():
        return
    try:
        batch_df.write \
            .format("org.apache.spark.sql.cassandra") \
            .option("keyspace", CASSANDRA_KEYSPACE) \
            .option("table", "measurements_by_location") \
            .mode("append") \
            .save()
        logger.info(f"Batch {batch_id}: wrote to measurements_by_location")
    except Exception as e:
        logger.error(f"Batch {batch_id}: error writing measurements_by_location – {e}")


def _write_parameter_batch(batch_df: DataFrame, batch_id: int):
    """Write a micro-batch of parameter analysis to Cassandra."""
    if batch_df.rdd.isEmpty():
        return
    try:
        batch_df.write \
            .format("org.apache.spark.sql.cassandra") \
            .option("keyspace", CASSANDRA_KEYSPACE) \
            .option("table", "parameter_analysis") \
            .mode("append") \
            .save()
        logger.info(f"Batch {batch_id}: wrote to parameter_analysis")
    except Exception as e:
        logger.error(f"Batch {batch_id}: error writing parameter_analysis – {e}")


def _write_unhealthy_batch(batch_df: DataFrame, batch_id: int):
    """Write a micro-batch of unhealthy readings to Cassandra."""
    if batch_df.rdd.isEmpty():
        return
    try:
        out = batch_df.withColumn(
            "measurement_utc", to_timestamp("measurement_utc")
        )
        out.write \
            .format("org.apache.spark.sql.cassandra") \
            .option("keyspace", CASSANDRA_KEYSPACE) \
            .option("table", "unhealthy_readings") \
            .mode("append") \
            .save()
        logger.info(f"Batch {batch_id}: wrote to unhealthy_readings")
    except Exception as e:
        logger.error(f"Batch {batch_id}: error writing unhealthy_readings – {e}")


class SparkStreamingConsumer:
    """Consumes Kafka messages and processes with Spark Structured Streaming"""

    def __init__(self):
        """Initialize Spark session"""
        self.spark = self._create_spark_session()
        logger.info("Spark session initialized")

    def _create_spark_session(self) -> SparkSession:
        return SparkSession.builder \
            .appName("AirQualityAnalytics") \
            .master("local[*]") \
            .config("spark.jars.packages",
                    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1,"
                    "com.datastax.spark:spark-cassandra-connector_2.12:3.4.1") \
            .config("spark.cassandra.connection.host", CASSANDRA_HOST) \
            .config("spark.cassandra.connection.port", str(CASSANDRA_PORT)) \
            .config("spark.cassandra.connection.keep_alive_ms", "30000") \
            .config("spark.sql.streaming.checkpointLocation", "/tmp/spark-checkpoint") \
            .config("spark.sql.adaptive.enabled", "false") \
            .getOrCreate()

    def read_kafka_stream(self):
        """Read and parse messages from Kafka topic."""
        logger.info(f"Reading from Kafka topic: {KAFKA_TOPIC}")

        raw = self.spark.readStream \
            .format("kafka") \
            .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS) \
            .option("subscribe", KAFKA_TOPIC) \
            .option("startingOffsets", "latest") \
            .option("failOnDataLoss", "false") \
            .load()

        parsed = raw.select(
            from_json(col("value").cast("string"), MESSAGE_SCHEMA).alias("d")
        ).select("d.*") \
         .withColumn("measurement_ts", to_timestamp(col("measurement_utc")))

        # ── Data cleaning before Cassandra writes ──
        cleaned = parsed.filter(
            # Reject null/negative values
            col("value").isNotNull() & (col("value") >= 0)
        ).filter(
            # Reject Unknown location or country
            (col("location_name").isNotNull()) &
            (col("country").isNotNull()) &
            (trim(col("location_name")) != "Unknown") &
            (trim(col("country")) != "Unknown") &
            (length(trim(col("location_name"))) > 0) &
            (length(trim(col("country"))) > 0)
        ).filter(
            # Reject invalid coordinates
            (col("latitude").between(-90, 90)) &
            (col("longitude").between(-180, 180))
        ).filter(
            # Reject invalid timestamps
            col("measurement_ts").isNotNull()
        )

        logger.info("Data cleaning filters applied to streaming pipeline")
        return cleaned

    # ---- Aggregation transforms ----

    def create_location_aggregates(self, df):
        return df.withWatermark("measurement_ts", "2 hours") \
            .groupBy(
                window("measurement_ts", "1 hour"),
                col("country"), col("city"),
                col("location_id"), col("location_name"),
                col("parameter"),
            ).agg(
                avg("value").alias("avg_value"),
                min("value").alias("min_value"),
                max("value").alias("max_value"),
                count("*").alias("measurement_count"),
            ).select(
                col("country"), col("city"),
                col("location_id"), col("location_name"),
                to_date("window.start").alias("measurement_date"),
                col("parameter"),
                col("avg_value"), col("min_value"), col("max_value"),
                col("measurement_count"),
                col("window.end").alias("last_updated"),
            )

    def create_parameter_analysis(self, df):
        return df.withWatermark("measurement_ts", "2 hours") \
            .groupBy(
                window("measurement_ts", "1 hour"),
                col("parameter"), col("country"),
                col("aqi_category"), col("measurement_hour"),
            ).agg(
                count("*").alias("measurement_count"),
                avg("value").alias("avg_value"),
            ).select(
                col("parameter"),
                to_date("window.start").alias("measurement_date"),
                col("country"), col("aqi_category"),
                col("measurement_count"), col("avg_value"),
                col("measurement_hour"),
            )

    def filter_unhealthy_readings(self, df):
        return df.filter(
            col("aqi_category").isin(
                "Unhealthy for Sensitive Groups",
                "Unhealthy", "Very Unhealthy", "Hazardous",
            )
        ).select(
            to_date("measurement_utc").alias("measurement_date"),
            col("measurement_utc"),
            col("location_id"), col("location_name"),
            col("country"), col("city"),
            col("parameter"), col("value"), col("aqi_category"),
            col("latitude"), col("longitude"),
            when(col("aqi_category") == "Hazardous", "Critical")
            .when(col("aqi_category") == "Very Unhealthy", "High")
            .when(col("aqi_category") == "Unhealthy", "Medium")
            .otherwise("Low")
            .alias("severity_level"),
        )

    # ---- Run ----

    def run(self):
        """Main streaming pipeline."""
        try:
            logger.info("Starting Spark Streaming Consumer...")
            df = self.read_kafka_stream()
            df.printSchema()

            # 1. Raw measurements
            q_raw = df.writeStream.outputMode("append") \
                .foreachBatch(_write_raw_batch) \
                .option("checkpointLocation", "/tmp/spark-checkpoint/raw_measurements") \
                .start()
            logger.info("Started streaming write to raw_measurements")

            # 2. Location aggregates
            loc_agg = self.create_location_aggregates(df)
            q_loc = loc_agg.writeStream.outputMode("update") \
                .foreachBatch(_write_location_batch) \
                .option("checkpointLocation", "/tmp/spark-checkpoint/measurements_by_location") \
                .start()
            logger.info("Started streaming write to measurements_by_location")

            # 3. Parameter analysis
            param = self.create_parameter_analysis(df)
            q_param = param.writeStream.outputMode("update") \
                .foreachBatch(_write_parameter_batch) \
                .option("checkpointLocation", "/tmp/spark-checkpoint/parameter_analysis") \
                .start()
            logger.info("Started streaming write to parameter_analysis")

            # 4. Unhealthy readings
            unhealthy = self.filter_unhealthy_readings(df)
            q_unh = unhealthy.writeStream.outputMode("append") \
                .foreachBatch(_write_unhealthy_batch) \
                .option("checkpointLocation", "/tmp/spark-checkpoint/unhealthy_readings") \
                .start()
            logger.info("Started streaming write to unhealthy_readings")

            logger.info("Streaming queries started, waiting for termination...")
            self.spark.streams.awaitAnyTermination()

        except Exception as e:
            logger.error(f"Error in streaming pipeline: {e}")
            raise
        finally:
            logger.info("Shutting down Spark session...")
            if self.spark:
                self.spark.stop()


if __name__ == "__main__":
    consumer = SparkStreamingConsumer()
    consumer.run()

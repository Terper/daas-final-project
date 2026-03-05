from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DoubleType,
)

spark = (
    SparkSession.builder.appName("TelemetryProcessor")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1,com.datastax.spark:spark-cassandra-connector_2.13:3.5.0",
    )
    .config("spark.cassandra.connection.host", "127.0.0.1")
    .getOrCreate()
)

schema = StructType(
    [
        StructField("device_id", StringType(), True),
        StructField("timestamp", DoubleType(), True),
        StructField("gpu_clock_mhz", IntegerType(), True),
        StructField("gpu_temp_c", DoubleType(), True),
        StructField("ram_gb", DoubleType(), True),
        StructField("fps", DoubleType(), True),
    ]
)

raw_kafka_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "metrics.telemetry")
    .option("startingOffsets", "earliest")
    .load()
)

base_df = (
    raw_kafka_df.selectExpr("CAST(value AS STRING)")
    .select(from_json(col("value"), schema).alias("data"))
    .select("data.*")
    .withColumn("timestamp", col("timestamp").cast("timestamp"))
)

raw_query = (
    base_df.writeStream.format("org.apache.spark.sql.cassandra")
    .option("keyspace", "monitor")
    .option("table", "telemetry_raw")
    .option("checkpointLocation", "/tmp/spark_checkpoints/raw")
    .start()
)

cleaned_df = base_df.filter((col("fps") > 0) & (col("gpu_temp_c") <= 100))

clean_query = (
    cleaned_df.writeStream.format("org.apache.spark.sql.cassandra")
    .option("keyspace", "monitor")
    .option("table", "telemetry_cleaned")
    .option("checkpointLocation", "/tmp/spark_checkpoints/cleaned")
    .start()
)

spark.streams.awaitAnyTermination()

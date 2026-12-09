import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, BooleanType, LongType, IntegerType

# Configuration MinIO (S3)
MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin123"

# Initialisation de Spark avec les connecteurs Delta et S3
spark = SparkSession.builder \
    .appName("FlightDelay_Bronze_Streaming") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,io.delta:delta-core_2.12:2.4.0,org.apache.hadoop:hadoop-aws:3.3.4") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT) \
    .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY) \
    .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY) \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# --- 1. Lecture du flux OpenSky (aircraft-states) ---
print("⏳ Lecture du topic aircraft-states...")
df_opensky = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "aircraft-states") \
    .option("startingOffsets", "earliest") \
    .load()

# Schéma des données OpenSky
schema_opensky = StructType([
    StructField("icao24", StringType(), True),
    StructField("callsign", StringType(), True),
    StructField("origin_country", StringType(), True),
    StructField("time_position", LongType(), True),
    StructField("last_contact", LongType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("baro_altitude", DoubleType(), True),
    StructField("on_ground", BooleanType(), True),
    StructField("velocity", DoubleType(), True),
    StructField("true_track", DoubleType(), True)
])

# Parsing du JSON
df_opensky_parsed = df_opensky.select(
    from_json(col("value").cast("string"), schema_opensky).alias("data"),
    current_timestamp().alias("ingestion_time")
).select("data.*", "ingestion_time")

# --- 2. Écriture dans MinIO (Bucket Bronze) ---
print("🚀 Écriture dans MinIO (bucket bronze)...")
query_opensky = df_opensky_parsed.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "s3a://bronze/checkpoints/aircraft_states") \
    .start("s3a://bronze/aircraft_states")

print("✅ Le streaming Bronze est lancé !")
query_opensky.awaitTermination()
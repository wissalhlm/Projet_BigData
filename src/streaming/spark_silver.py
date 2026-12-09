import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

# Configuration MinIO (S3)
MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin123"

# Initialisation de Spark
spark = SparkSession.builder \
    .appName("FlightDelay_Silver_Streaming") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT) \
    .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY) \
    .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY) \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("⏳ Lecture du flux Bronze (aircraft_states)...")
# On lit le flux Delta qui est en train d'être alimenté par le job Bronze
df_bronze = spark.readStream \
    .format("delta") \
    .load("s3a://bronze/aircraft_states")

print("🧹 Application des règles de nettoyage (Silver)...")
# RÈGLES DE NETTOYAGE (qualité des données) :
# 1. On supprime les avions sans callsign (identifiant de vol)
# 2. On supprime les avions sans latitude ou sans longitude (position inconnue)
df_silver = df_bronze.filter(
    col("callsign").isNotNull() & 
    (col("callsign") != "") & 
    col("latitude").isNotNull() & 
    col("longitude").isNotNull()
)

print("🚀 Écriture dans MinIO (bucket silver)...")
query_silver = df_silver.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "s3a://silver/checkpoints/aircraft_states") \
    .start("s3a://silver/aircraft_states")

print("✅ Le streaming Silver est lancé !")
query_silver.awaitTermination()
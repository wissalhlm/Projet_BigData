"""
Consumer du topic Kafka `weather-metar` (producteur : producer_metar.py,
donnees METAR de l'Aviation Weather Center pour les aeroports marocains).

Lit le flux, parse le JSON METAR et ecrit :
  - Delta  : s3a://flightdelay-lake/gold/weather_live
  - JDBC   : table gold_weather_live (Postgres) pour Grafana / le portail

    docker compose exec spark-streaming python -m src.streaming.spark_metar
"""
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType
)

# Configuration (variables d'environnement du compose unifie)
MINIO_ENDPOINT = os.environ["S3_ENDPOINT"]
MINIO_ACCESS_KEY = os.environ["S3_ACCESS_KEY"]
MINIO_SECRET_KEY = os.environ["S3_SECRET_KEY"]
POSTGRES_URL = "jdbc:postgresql://{}:{}/{}".format(
    os.environ.get("PG_HOST", "postgres"),
    os.environ.get("PG_PORT", "5432"),
    os.environ.get("PG_DB", "flightdelay"),
)
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
LAKE = "s3a://flightdelay-lake"

spark = SparkSession.builder \
    .appName("FlightDelay_METAR_Consumer") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT) \
    .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY) \
    .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY) \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Champs METAR (format JSON de aviationweather.gov/api/data/metar).
# Tous nullable : une station peut ne pas rapporter certains champs.
schema = StructType([
    StructField("icaoId", StringType()),
    StructField("receiptTime", StringType()),
    StructField("obsTime", StringType()),
    StructField("temp", DoubleType()),
    StructField("dewp", DoubleType()),
    StructField("wdir", StringType()),   # texte : l'API renvoie "VRB" quand le vent est variable
    StructField("wspd", DoubleType()),
    StructField("visib", StringType()),
    StructField("altim", DoubleType()),
    StructField("wxString", StringType()),
    StructField("rawOb", StringType()),
])

print("Meteo : lecture de Kafka (topic weather-metar)...")
df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
    .option("subscribe", "weather-metar") \
    .option("startingOffsets", "earliest") \
    .load()

df = df_kafka.select(
    from_json(col("value").cast("string"), schema).alias("metar"),
    current_timestamp().alias("ingestion_time")
).select("metar.*", "ingestion_time") \
 .filter(col("icaoId").isNotNull())


def write_metar(batch_df, batch_id):
    print(f"Traitement batch meteo {batch_id}...")
    batch_df = batch_df.withColumn("ingestion_time", col("ingestion_time").cast("string"))

    batch_df.write.format("delta") \
        .option("mergeSchema", "true") \
        .mode("append") \
        .save(f"{LAKE}/gold/weather_live")

    batch_df.write.format("jdbc") \
        .option("url", POSTGRES_URL) \
        .option("dbtable", "gold_weather_live") \
        .option("user", os.environ["PG_USER"]) \
        .option("password", os.environ["PG_PASSWORD"]) \
        .option("driver", "org.postgresql.Driver") \
        .mode("append") \
        .save()

    print(f"Batch meteo {batch_id} exporte (Delta + PostgreSQL).")


query = df.writeStream \
    .foreachBatch(write_metar) \
    .option("checkpointLocation", f"{LAKE}/checkpoints/metar") \
    .start()

print("Consumer METAR lance !")
query.awaitTermination()

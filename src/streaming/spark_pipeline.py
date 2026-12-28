from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit, from_json, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, BooleanType, LongType

import os

# Configuration
MINIO_ENDPOINT = os.environ["S3_ENDPOINT"]
MINIO_ACCESS_KEY = os.environ["S3_ACCESS_KEY"]
MINIO_SECRET_KEY = os.environ["S3_SECRET_KEY"]
LAKE = "s3a://flightdelay-lake"
POSTGRES_URL = f"jdbc:postgresql://{os.environ['PG_HOST']}:{os.environ['PG_PORT']}/{os.environ['PG_DB']}"

spark = SparkSession.builder \
    .appName("FlightDelay_Full_Pipeline") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT) \
    .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY) \
    .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY) \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# 1. LECTURE KAFKA (BRONZE)
print("⏳ Lecture de Kafka (Bronze)...")
df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")) \
    .option("subscribe", "aircraft-states") \
    .option("startingOffsets", "earliest") \
    .load()

schema = StructType([
    StructField("icao24", StringType()), StructField("callsign", StringType()),
    StructField("origin_country", StringType()), StructField("time_position", LongType()),
    StructField("last_contact", LongType()), StructField("longitude", DoubleType()),
    StructField("latitude", DoubleType()), StructField("baro_altitude", DoubleType()),
    StructField("on_ground", BooleanType()), StructField("velocity", DoubleType()),
    StructField("true_track", DoubleType())
])

df_parsed = df_kafka.select(
    from_json(col("value").cast("string"), schema).alias("data"),
    current_timestamp().alias("ingestion_time")
).select("data.*", "ingestion_time")

# 2. NETTOYAGE (SILVER)
print("🧹 Nettoyage (Silver)...")
df_silver = df_parsed.filter(
    col("callsign").isNotNull() & 
    (col("callsign") != "") & 
    col("latitude").isNotNull() & 
    col("longitude").isNotNull()
)

# 3. ÉCRITURE ET EXPORT (GOLD + POSTGRES)
def write_to_gold(df, batch_id):
    print(f"🔄 Traitement batch {batch_id}...")
    # Cast pour éviter les conflits
    df = df.withColumn("ingestion_time", col("ingestion_time").cast("string"))
    
    # Écriture MinIO (Silver : alimente la reconciliation Gold de spark_gold.py)
    df.write.format("delta").option("mergeSchema", "true").mode("append").save(f"{LAKE}/silver/aircraft_states")

    # Écriture MinIO (Gold)
    df.write.format("delta").option("mergeSchema", "true").mode("append").save(f"{LAKE}/gold/flights_live")
    
    # Écriture PostgreSQL (Grafana)
    df.write \
        .format("jdbc") \
        .option("url", POSTGRES_URL) \
        .option("dbtable", "gold_flights_live") \
        .option("user", os.environ["PG_USER"]) \
        .option("password", os.environ["PG_PASSWORD"]) \
        .option("driver", "org.postgresql.Driver") \
        .mode("append") \
        .save()
    print(f"✅ Batch {batch_id} exporté dans MinIO et PostgreSQL.")

print("🚀 Lancement du pipeline complet...")
query = df_silver.writeStream \
    .foreachBatch(write_to_gold) \
    .option("checkpointLocation", f"{LAKE}/checkpoints/pipeline") \
    .start()

print("✅ Le pipeline complet est lancé !")
query.awaitTermination()
from pyspark.sql import SparkSession
from pyspark.sql.functions import lit, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, BooleanType, LongType

# Configuration MinIO
MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin123"

spark = SparkSession.builder \
    .appName("Generate_Batch_Mock") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT) \
    .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY) \
    .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY) \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

# On crée un schéma qui ressemble aux données d'avions
schema = StructType([
    StructField("icao24", StringType(), True),
    StructField("callsign", StringType(), True),
    StructField("origin_country", StringType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("baro_altitude", DoubleType(), True),
    StructField("on_ground", BooleanType(), True),
    StructField("velocity", DoubleType(), True),
    StructField("is_provisional", BooleanType(), True),
    StructField("ingestion_time", StringType(), True)
])

# On crée 5 fausses lignes
data = [
    ("abc123", "AFR123", "France", 2.35, 48.85, 10000.0, False, 250.0, False, "2026-12-09 10:00:00"),
    ("def456", "DLH456", "Germany", 8.68, 50.11, 11000.0, False, 260.0, False, "2026-12-09 10:00:00"),
    ("ghi789", "BAW789", "UK", -0.45, 51.47, 9000.0, False, 240.0, False, "2026-12-09 10:00:00"),
    ("jkl012", "RAM012", "Morocco", -7.58, 33.57, 8000.0, False, 230.0, False, "2026-12-09 10:00:00"),
    ("mno345", "UAE345", "UAE", 55.27, 25.25, 12000.0, False, 270.0, False, "2026-12-09 10:00:00")
]

df = spark.createDataFrame(data, schema)

print("🚀 Écriture des données batch (mock) dans MinIO (gold/flights)...")
# On écrit dans le bucket gold, dossier flights
df.write.format("delta").mode("overwrite").save("s3a://gold/flights")

print("✅ Données batch générées avec succès !")
spark.stop()
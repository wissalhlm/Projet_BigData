from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit

# Configuration MinIO
MINIO_ENDPOINT = "http://minio:9000"
MINIO_ACCESS_KEY = "minioadmin"
MINIO_SECRET_KEY = "minioadmin123"

# Configuration PostgreSQL (JDBC)
POSTGRES_URL = "jdbc:postgresql://postgres:5432/postgres"
POSTGRES_USER = "admin"
POSTGRES_PASSWORD = "admin123"
POSTGRES_TABLE = "gold_flights_live"

spark = SparkSession.builder \
    .appName("FlightDelay_Gold_Reconciliation") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT) \
    .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY) \
    .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY) \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("⏳ Lecture du flux Silver (temps réel)...")
df_silver = spark.readStream \
    .format("delta") \
    .load("s3a://silver/aircraft_states")

df_gold_provisional = df_silver.withColumn("is_provisional", lit(True))

def write_to_gold(df, batch_id):
    print(f"🔄 Traitement du micro-batch {batch_id} pour la couche Gold...")
    
    # 1. Correction de type
    df = df.withColumn("ingestion_time", col("ingestion_time").cast("string"))
    df.createOrReplaceTempView("new_data")
    
    try:
        # 2. Lecture et MERGE dans MinIO
        df_gold = spark.read.format("delta").load("s3a://gold/flights")
        df_gold.createOrReplaceTempView("gold_table")
        
        spark.sql("""
            MERGE INTO gold_table AS gold
            USING new_data AS new
            ON gold.icao24 = new.icao24
            WHEN MATCHED AND gold.is_provisional = true THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
        
        # Sauvegarde MinIO
        spark.sql("SELECT * FROM gold_table") \
            .write.format("delta").option("mergeSchema", "true").mode("overwrite").save("s3a://gold/flights")
        
        # --- NOUVEAU : EXPORT VERS POSTGRESQL POUR GRAFANA ---
        print(f"🐘 Export du batch {batch_id} vers PostgreSQL...")
        df.write \
            .format("jdbc") \
            .option("url", POSTGRES_URL) \
            .option("dbtable", POSTGRES_TABLE) \
            .option("user", POSTGRES_USER) \
            .option("password", POSTGRES_PASSWORD) \
            .option("driver", "org.postgresql.Driver") \
            .mode("append") \
            .save()
        
        print(f"✅ Micro-batch {batch_id} exporté vers MinIO et PostgreSQL.")
        
    except Exception as e:
        print(f"📦 Création de la table Gold initiale... ({e})")
        df.write.format("delta").option("mergeSchema", "true").mode("overwrite").save("s3a://gold/flights")

print("🚀 Lancement du job Gold...")
query_gold = df_gold_provisional.writeStream \
    .foreachBatch(write_to_gold) \
    .option("checkpointLocation", "s3a://gold/checkpoints/flights") \
    .start()

print("✅ Le streaming Gold est lancé !")
query_gold.awaitTermination()
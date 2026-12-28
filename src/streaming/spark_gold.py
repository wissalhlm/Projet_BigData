import os

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, desc, lit, row_number
from pyspark.sql.window import Window

# Configuration (variables d'environnement du compose unifie)
MINIO_ENDPOINT = os.environ["S3_ENDPOINT"]
MINIO_ACCESS_KEY = os.environ["S3_ACCESS_KEY"]
MINIO_SECRET_KEY = os.environ["S3_SECRET_KEY"]
POSTGRES_URL = "jdbc:postgresql://{}:{}/{}".format(
    os.environ.get("PG_HOST", "postgres"),
    os.environ.get("PG_PORT", "5432"),
    os.environ.get("PG_DB", "flightdelay"),
)
POSTGRES_USER = os.environ["PG_USER"]
POSTGRES_PASSWORD = os.environ["PG_PASSWORD"]
POSTGRES_TABLE = "gold_flights"

LAKE = "s3a://flightdelay-lake"
GOLD_PATH = f"{LAKE}/gold/flights"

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
    .load(f"{LAKE}/silver/aircraft_states")

df_gold_provisional = df_silver.withColumn("is_provisional", lit(True))

def write_to_gold(df, batch_id):
    print(f"🔄 Traitement du micro-batch {batch_id} pour la couche Gold...")

    # 1. Correction de type + dedoublonnage du batch : un micro-batch peut
    #    contenir plusieurs positions du meme avion ; on ne garde que la plus
    #    recente (time_position = epoch OpenSky) pour eviter les INSERT en
    #    double lors du MERGE.
    df = df.withColumn("ingestion_time", col("ingestion_time").cast("string"))
    w = Window.partitionBy("icao24").orderBy(desc("time_position"), desc("ingestion_time"))
    df = (df.withColumn("_rn", row_number().over(w))
            .filter(col("_rn") == 1)
            .drop("_rn"))

    # 2. Réconciliation dans MinIO : une ligne par avion (icao24).
    #    Les lignes issues du batch (is_provisional = false) ne sont jamais
    #    ecrasees par les positions provisoires du streaming.
    if DeltaTable.isDeltaTable(spark, GOLD_PATH):
        target = DeltaTable.forPath(spark, GOLD_PATH)
        (target.alias("gold")
               .merge(df.alias("new"), "gold.icao24 = new.icao24")
               .whenMatchedUpdateAll(condition="gold.is_provisional = true")
               .whenNotMatchedInsertAll()
               .execute())
    else:
        df.write.format("delta").option("mergeSchema", "true").mode("overwrite").save(GOLD_PATH)

    # 3. Export de l'etat consolide (dernier point par avion) vers PostgreSQL
    print(f"🐘 Export de l'etat Gold vers PostgreSQL...")
    spark.read.format("delta").load(GOLD_PATH) \
        .write.format("jdbc") \
        .option("url", POSTGRES_URL) \
        .option("dbtable", POSTGRES_TABLE) \
        .option("user", POSTGRES_USER) \
        .option("password", POSTGRES_PASSWORD) \
        .option("driver", "org.postgresql.Driver") \
        .mode("overwrite") \
        .save()

    print(f"✅ Micro-batch {batch_id} réconcilié et exporté.")

print("🚀 Lancement du job Gold...")
query_gold = df_gold_provisional.writeStream \
    .foreachBatch(write_to_gold) \
    .option("checkpointLocation", f"{LAKE}/checkpoints/gold") \
    .start()

print("✅ Le streaming Gold est lancé !")
query_gold.awaitTermination()
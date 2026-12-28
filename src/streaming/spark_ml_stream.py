import os
import mlflow
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, current_timestamp, lit, substring, lpad, when, udf
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)
from pyspark.ml import PipelineModel

# Configuration
MINIO_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.environ["S3_ACCESS_KEY"]
MINIO_SECRET_KEY = os.environ["S3_SECRET_KEY"]
POSTGRES_URL = "jdbc:postgresql://{}:{}/{}".format(
    os.environ.get("PG_HOST", "postgres"),
    os.environ.get("PG_PORT", "5432"),
    os.environ.get("PG_DB", "flightdelay"),
)
PG_USER = os.environ["PG_USER"]
PG_PASSWORD = os.environ["PG_PASSWORD"]
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
LAKE = "s3a://flightdelay-lake"

MLFLOW_URI = os.environ.get("MLFLOW_TRACKING_URI", "http://mlflow:5000")
MODEL_URI = "models:/flightdelay-arr-delay/Production"

spark = SparkSession.builder \
    .appName("FlightDelay_ML_Streaming") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT) \
    .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY) \
    .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY) \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Schéma des messages BTS envoyés dans Kafka topic flight-events
schema = StructType([
    StructField("flight_id", StringType()),
    StructField("flight_date", StringType()),
    StructField("year", IntegerType()),
    StructField("carrier_code", StringType()),
    StructField("carrier_dot_id", IntegerType()),
    StructField("flight_number", IntegerType()),
    StructField("origin", StringType()),
    StructField("dest", StringType()),
    StructField("dep_time_block", StringType()),
    StructField("arr_time_block", StringType()),
    StructField("crs_dep_time", StringType()),
    StructField("crs_arr_time", StringType()),
    StructField("month", IntegerType()),
    StructField("day_of_month", IntegerType()),
    StructField("day_of_week", IntegerType()),
    StructField("distance_miles", DoubleType()),
    StructField("distance_group", IntegerType()),
    StructField("crs_elapsed_time_min", DoubleType()),
    StructField("arr_del15", IntegerType()),
])

# Lecture Kafka
df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
    .option("subscribe", "flight-events") \
    .option("startingOffsets", "earliest") \
    .load()

df = df_kafka.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# Extraction de l'heure depuis hhmm (2400 -> 0)
def hhmm_hour(c):
    s = lpad(c.cast("string"), 4, "0")
    hh = substring(s, 1, 2).cast("int")
    return when(hh == 24, 0).otherwise(hh)

df = df.withColumn("dep_hour", hhmm_hour(col("crs_dep_time"))) \
       .withColumn("arr_hour", hhmm_hour(col("crs_arr_time")))

# Chargement du modèle MLflow sans passer par Hadoop/DFS
mlflow.set_tracking_uri(MLFLOW_URI)
# Après
local_model_dir = mlflow.artifacts.download_artifacts(artifact_uri=MODEL_URI)
sparkml_path = os.path.join(local_model_dir, "sparkml")
model = PipelineModel.load(sparkml_path)

# Extraction de prob_1 depuis le vecteur probability
extract_prob_1 = udf(lambda v: float(v[1]) if v is not None else None, DoubleType())

# Colonnes exactes de la table PostgreSQL gold_predictions_stream
PG_COLS = [
    "flight_id", "flight_date", "year", "carrier_code", "carrier_dot_id",
    "flight_number", "origin", "dest", "dep_time_block", "arr_time_block",
    "crs_dep_time", "crs_arr_time", "month", "day_of_month", "day_of_week",
    "distance_miles", "distance_group", "crs_elapsed_time_min", "arr_del15",
    "dep_hour", "arr_hour", "prediction", "prob_1", "source", "predicted_at"
]

def write_predictions(batch_df, batch_id):
    print(f"🔄 Scoring batch {batch_id}...")

    scored = model.transform(batch_df) \
        .withColumn("prob_1", extract_prob_1(col("probability"))) \
        .withColumn("prediction", col("prediction").cast("int")) \
        .withColumn("source", lit("stream")) \
        .withColumn("predicted_at", current_timestamp().cast("string"))

    # 1) MinIO (Delta)
    scored.write.format("delta") \
        .option("mergeSchema", "true") \
        .mode("append") \
        .save(f"{LAKE}/gold/predictions_stream")

    # 2) PostgreSQL (uniquement les colonnes attendues, sans les vectors)
    scored_pg = scored.select(*PG_COLS)

    scored_pg.write.format("jdbc") \
        .option("url", POSTGRES_URL) \
        .option("dbtable", "gold_predictions_stream") \
        .option("user", PG_USER) \
        .option("password", PG_PASSWORD) \
        .option("driver", "org.postgresql.Driver") \
        .mode("append") \
        .save()

    print(f"✅ Batch {batch_id} scoré et exporté.")

query = df.writeStream \
    .foreachBatch(write_predictions) \
    .option("checkpointLocation", f"{LAKE}/checkpoints/predictions_stream_v2") \
    .start()

print("🚀 ML Streaming lancé !")
query.awaitTermination()
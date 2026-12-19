import mlflow
import mlflow.spark
from mlflow.tracking import MlflowClient
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.classification import LogisticRegression

MLFLOW_URI = "http://mlflow:5000"
MODEL_NAME = "flightdelay-arr-delay"

spark = SparkSession.builder \
    .appName("CreateTempModel") \
    .config("spark.jars.packages", "org.mlflow:mlflow-spark_2.12:2.17.2") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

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
    StructField("dep_hour", IntegerType()),
    StructField("arr_hour", IntegerType()),
    StructField("label", IntegerType()),
])

data = [
    ("f1", "2026-12-09", 2026, "AA", 19805, 100, "JFK", "LAX", "0800", "1100",
     "0800", "1100", 12, 9, 3, 2475.0, 6, 360.0, 8, 11, 0),
    ("f2", "2026-12-09", 2026, "DL", 20000, 200, "ATL", "ORD", "0900", "1000",
     "0900", "1000", 12, 9, 3, 600.0, 2, 120.0, 9, 10, 1),
]

df = spark.createDataFrame(data, schema)

cat_cols = ["carrier_code", "origin", "dest", "dep_time_block", "arr_time_block"]
num_cols = [
    "month", "day_of_month", "day_of_week", "distance_miles", "distance_group",
    "crs_elapsed_time_min", "flight_number", "carrier_dot_id", "dep_hour", "arr_hour"
]

indexers = [
    StringIndexer(inputCol=c, outputCol=c + "_idx", handleInvalid="keep")
    for c in cat_cols
]

assembler = VectorAssembler(
    inputCols=[c + "_idx" for c in cat_cols] + num_cols,
    outputCol="features",
    handleInvalid="skip"
)

lr = LogisticRegression(
    featuresCol="features",
    labelCol="label",
    predictionCol="prediction",
    probabilityCol="probability",
    maxIter=5
)

pipeline = Pipeline(stages=indexers + [assembler, lr])
model = pipeline.fit(df)

mlflow.set_tracking_uri(MLFLOW_URI)

with mlflow.start_run(run_name="temp-model-for-streaming-test-v2") as run:
    mlflow.spark.log_model(
        spark_model=model,
        artifact_path="model",
        dfs_tmpdir="/tmp/spark_model_tmp",
        registered_model_name=MODEL_NAME
    )

client = MlflowClient(tracking_uri=MLFLOW_URI)
versions = client.search_model_versions(f"name='{MODEL_NAME}'")
latest = max(versions, key=lambda v: int(v.version))

client.transition_model_version_stage(
    name=MODEL_NAME,
    version=latest.version,
    stage="Production",
    archive_existing_versions=True
)

print(f"✅ Modèle temporaire v{latest.version} enregistré et mis en Production (v1 archivée)")
spark.stop()
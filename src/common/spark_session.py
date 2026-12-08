"""
Creation de la SparkSession commune : Delta Lake + acces S3A a MinIO.

Usage :
    from src.common.spark_session import get_spark
    spark = get_spark("bronze_bts")
"""
from __future__ import annotations

import os

from pyspark.sql import SparkSession

from src.common import config


def get_spark(app_name: str = "flightdelay-batch", extra_conf: dict | None = None) -> SparkSession:
    if not config.S3_ACCESS_KEY or not config.S3_SECRET_KEY:
        raise RuntimeError(
            "S3_ACCESS_KEY / S3_SECRET_KEY absents : lancer le script dans le conteneur spark-batch "
            "(dcb exec spark-batch ...), qui recoit les identifiants depuis le fichier .env"
        )

    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "4g"))
        # --- Delta Lake ---
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # --- S3A -> MinIO ---
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", config.S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", config.S3_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", config.S3_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")  # MinIO : bucket dans le chemin, pas dans le DNS
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(config.S3_ENDPOINT.startswith("https")).lower())
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        # --- Reglages pour un PC (mode local) ---
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "16"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "true")
        # Nettoyage des fichiers temporaires de Spark (shuffle) toutes les minutes au lieu de 30 :
        # evite qu'un long traitement remplisse le disque (incident Silver, decembre 2026)
        .config("spark.cleaner.periodicGC.interval", "1min")
    )
    for key, value in (extra_conf or {}).items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark

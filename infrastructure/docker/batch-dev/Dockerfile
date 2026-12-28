# Image Spark batch de developpement (Membre 1 - Samia)
# Spark 3.5.8 (PySpark) + Delta Lake 3.3.2 + connecteur S3A pour MinIO, Java 17, Python 3.11
FROM python:3.11-slim-bookworm AS batch

ARG DELTA_VERSION=3.3.2
ARG HADOOP_VERSION=3.3.4
ARG AWS_SDK_VERSION=1.12.262

# Java 17 (obligatoire pour Spark)
RUN set -eux; \
    mkdir -p /usr/share/man/man1; \
    apt-get update; \
    apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps; \
    rm -rf /var/lib/apt/lists/*; \
    ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java
ENV JAVA_HOME=/opt/java
# Resilience reseau : gros telechargements (pyspark ~318 Mo) sur connexion lente
ENV PIP_DEFAULT_TIMEOUT=300
ENV PIP_RETRIES=10

# PySpark, delta-spark, boto3
COPY requirements-batch.txt /tmp/requirements-batch.txt
RUN pip install --no-cache-dir -r /tmp/requirements-batch.txt

# JAR Delta + S3A ajoutes directement dans Spark : aucun telechargement au demarrage.
# Chaque JAR est telecharge avec reprises automatiques (gros fichier AWS ~280 Mo)
# puis verifie avec l'empreinte SHA-1 publiee par Maven Central.
ENV SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark
RUN set -eux; \
    cd "$SPARK_HOME/jars"; \
    test -f "hadoop-client-api-${HADOOP_VERSION}.jar" || { echo "Hadoop de Spark != ${HADOOP_VERSION} : versions incompatibles"; exit 1; }; \
    M=https://repo1.maven.org/maven2; \
    dl() { \
        f="$(basename "$1")"; \
        curl -fSL --http1.1 --retry 8 --retry-delay 5 --retry-all-errors -o "$f" "$M/$1"; \
        sha="$(curl -fsSL --retry 5 --retry-all-errors "$M/$1.sha1" | cut -d' ' -f1 | tr -d '\r\n')"; \
        echo "$sha  $f" | sha1sum -c -; \
    }; \
    dl "io/delta/delta-spark_2.12/${DELTA_VERSION}/delta-spark_2.12-${DELTA_VERSION}.jar"; \
    dl "io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar"; \
    dl "org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar"; \
    dl "com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_VERSION}/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar"; \
    ls -1 | grep -E "delta|hadoop-aws|aws-java-sdk"

# Great Expectations (etape 5.4), couche separee : les couches precedentes restent en cache
COPY requirements-quality.txt /tmp/requirements-quality.txt
RUN pip install --no-cache-dir -r /tmp/requirements-quality.txt

# Pilote JDBC PostgreSQL (etape 7.2) : integre a l'image pour ne rien telecharger au demarrage de Spark
ARG PG_JDBC_VERSION=42.7.9
RUN set -eux; \
    cd "$SPARK_HOME/jars"; \
    M=https://repo1.maven.org/maven2/org/postgresql/postgresql/${PG_JDBC_VERSION}; \
    f="postgresql-${PG_JDBC_VERSION}.jar"; \
    curl -fSL --http1.1 --retry 8 --retry-delay 5 --retry-all-errors -o "$f" "$M/$f"; \
    sha="$(curl -fsSL --retry 5 --retry-all-errors "$M/$f.sha1" | cut -d' ' -f1 | tr -d '\r\n')"; \
    echo "$sha  $f" | sha1sum -c -

# Outils de test (etape 8) : couche separee, les couches precedentes restent en cache
COPY requirements-dev.txt /tmp/requirements-dev.txt
RUN pip install --no-cache-dir -r /tmp/requirements-dev.txt

WORKDIR /workspace
ENV PYTHONPATH=/workspace
CMD ["sleep", "infinity"]

# =====================================================================
# Image COMMUNE de la plateforme (docker-compose.yml a la racine du depot)
# = image batch ci-dessus + connecteur Kafka (streaming, Membre 2)
#   + dependances ML (Membre 3). Construite avec :
#     docker compose build spark-batch
# Le compose batch-dev seul continue de construire l'etape "batch".
# =====================================================================
FROM batch AS platform

# Connecteur Kafka de Spark Structured Streaming, aligne sur Spark 3.5.8
# (versions des dependances lues dans le POM spark-sql-kafka-0-10_2.12-3.5.8).
ARG SPARK_VERSION=3.5.8
ARG KAFKA_CLIENTS_VERSION=3.4.1
ARG COMMONS_POOL2_VERSION=2.11.1
RUN set -eux; \
    cd "$SPARK_HOME/jars"; \
    test -f "spark-core_2.12-${SPARK_VERSION}.jar" || { echo "Spark de l'image != ${SPARK_VERSION} : versions incompatibles"; exit 1; }; \
    M=https://repo1.maven.org/maven2; \
    dl() { \
        f="$(basename "$1")"; \
        if [ -f "$f" ]; then echo "deja present : $f"; return 0; fi; \
        curl -fSL --http1.1 --retry 8 --retry-delay 5 --retry-all-errors -o "$f" "$M/$1"; \
        sha="$(curl -fsSL --retry 5 --retry-all-errors "$M/$1.sha1" | cut -d' ' -f1 | tr -d '\r\n')"; \
        echo "$sha  $f" | sha1sum -c -; \
    }; \
    dl "org/apache/spark/spark-sql-kafka-0-10_2.12/${SPARK_VERSION}/spark-sql-kafka-0-10_2.12-${SPARK_VERSION}.jar"; \
    dl "org/apache/spark/spark-token-provider-kafka-0-10_2.12/${SPARK_VERSION}/spark-token-provider-kafka-0-10_2.12-${SPARK_VERSION}.jar"; \
    dl "org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar"; \
    dl "org/apache/commons/commons-pool2/${COMMONS_POOL2_VERSION}/commons-pool2-${COMMONS_POOL2_VERSION}.jar"; \
    ls -1 | grep -E "kafka|pool2"

# Dependances ML (mlflow 2.19.0...) : meme fichier que l'image ml-dev de Wissal
# (contexte de build "ml" = infrastructure/docker/ml-dev, declare dans le compose racine)
COPY --from=ml requirements-ml.txt /tmp/requirements-ml.txt
RUN pip install --no-cache-dir -r /tmp/requirements-ml.txt

WORKDIR /workspace
ENV PYTHONPATH=/workspace
CMD ["sleep", "infinity"]

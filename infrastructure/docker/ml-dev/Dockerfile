# Image Spark ML de developpement (Membre 3 - Wissal)
# PART de l'image batch existante (meme Spark 3.5.8 / Delta 3.3.2 / Java 17)
# et ajoute uniquement mlflow. A construire APRES l'image de base :
#   docker compose -f infrastructure/docker/batch-dev/docker-compose.yml build spark-batch
FROM flightdelay/spark-batch:3.5.8-delta3.3.2

COPY requirements-ml.txt /tmp/requirements-ml.txt
RUN pip install --no-cache-dir -r /tmp/requirements-ml.txt

WORKDIR /workspace
ENV PYTHONPATH=/workspace
CMD ["sleep", "infinity"]

import json
import time
import logging
import requests
from kafka import KafkaProducer

# Configuration
KAFKA_BROKER = 'localhost:9092'
KAFKA_TOPIC = "weather-metar"

METAR_STATIONS = ["GMMN", "GMME", "GMMX"]
METAR_API_URL = "https://aviationweather.gov/api/data/metar"

INTERVAL_SECONDS = 300

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)

def create_kafka_producer():
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BROKER,
            value_serializer=lambda value: json.dumps(value).encode("utf-8"),
            acks="all",
            retries=5
        )
        logger.info("✅ Connecté à Kafka avec succès.")
        return producer
    except Exception as e:
        logger.error(f"❌ Erreur de connexion à Kafka : {e}")
        return None

def get_metar_data():
    params = {
        "ids": ",".join(METAR_STATIONS),
        "format": "json"
    }

    try:
        response = requests.get(
            METAR_API_URL,
            params=params,
            timeout=30,
            headers={"User-Agent": "WeatherMETARProducer/1.0"}
        )

        logger.info("Statut HTTP : %s", response.status_code)
        
        if not response.text.strip():
            logger.warning("Réponse API vide.")
            return []

        data = response.json()

        if not isinstance(data, list):
            logger.error("Format JSON inattendu.")
            return []

        logger.info("%s observations récupérées.", len(data))
        return data

    except requests.exceptions.RequestException as error:
        logger.error("Erreur HTTP/API : %s", error)
    except ValueError as error:
        logger.error("Erreur de lecture JSON : %s", error)

    return []

def send_to_kafka(producer, metar_data):
    sent_count = 0
    for metar in metar_data:
        try:
            future = producer.send(KAFKA_TOPIC, value=metar)
            metadata = future.get(timeout=10)
            sent_count += 1
            logger.info("Message envoyé : %s | Topic : %s", metar.get("icaoId", "inconnu"), metadata.topic)
        except Exception as error:
            logger.error("Erreur envoi Kafka : %s", error)

    producer.flush()
    logger.info("%s messages envoyés.", sent_count)

def main():
    producer = None
    try:
        producer = create_kafka_producer()
        if not producer:
            return

        while True:
            logger.info("Récupération des données METAR...")
            metar_data = get_metar_data()

            if metar_data:
                send_to_kafka(producer, metar_data)
            else:
                logger.warning("Aucune donnée METAR récupérée.")

            logger.info("Attente de 5 minutes...")
            time.sleep(INTERVAL_SECONDS)

    except KeyboardInterrupt:
        logger.info("Arrêt du producteur.")
    finally:
        if producer:
            producer.flush()
            producer.close()
            logger.info("Producteur fermé.")

if __name__ == "__main__":
    main()
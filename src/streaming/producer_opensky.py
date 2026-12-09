import requests
import json
import time
from kafka import KafkaProducer
import logging
import os

# Configuration des logs
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# Configuration Kafka
KAFKA_BROKER = 'localhost:9092'
TOPIC_NAME = 'aircraft-states'

# Configuration OpenSky (pour le prototype, on utilise l'accès public sans OAuth2 pour tester)
# Note : L'API publique est limitée en nombre de requêtes, mais suffisante pour tester.
OPENSKY_URL = 'https://opensky-network.org/api/states/all'

def create_producer():
    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        logging.info("✅ Connecté à Kafka avec succès.")
        return producer
    except Exception as e:
        logging.error(f"❌ Erreur de connexion à Kafka : {e}")
        return None

def fetch_opensky_data():
    try:
        # On ajoute un timeout pour éviter que le script ne se bloque
        response = requests.get(OPENSKY_URL, timeout=15)
        response.raise_for_status()
        data = response.json()
        
        # L'API renvoie une liste d'états (avions)
        if data and 'states' in data and data['states']:
            logging.info(f"✈️ {len(data['states'])} avions récupérés depuis OpenSky.")
            return data['states']
        else:
            logging.warning("⚠️ Aucune donnée d'avion reçue (peut-être à cause de la limite de l'API).")
            return []
    except Exception as e:
        logging.error(f"❌ Erreur lors de la requête OpenSky : {e}")
        return []

def main():
    logging.info("🚀 Démarrage du producteur OpenSky...")
    producer = create_producer()
    if not producer:
        return

    try:
        while True:
            states = fetch_opensky_data()
            
            # On envoie les données dans Kafka
            for state in states:
                # On crée un petit dictionnaire propre pour chaque avion
                # L'indexation des données renvoyées par OpenSky est standardisée
                aircraft_data = {
                    "icao24": state[0],
                    "callsign": state[1].strip() if state[1] else None,
                    "origin_country": state[2],
                    "time_position": state[3],
                    "last_contact": state[4],
                    "longitude": state[5],
                    "latitude": state[6],
                    "baro_altitude": state[7],
                    "on_ground": state[8],
                    "velocity": state[9],
                    "true_track": state[10],
                }
                
                # Envoi dans Kafka
                producer.send(TOPIC_NAME, aircraft_data)
            
            producer.flush()
            logging.info(f"✅ {len(states)} messages envoyés dans le topic '{TOPIC_NAME}'.")
            
            # On attend 60 secondes avant la prochaine requête (pour respecter l'API)
            logging.info("⏳ Attente de 60 secondes avant la prochaine requête...")
            time.sleep(60)

    except KeyboardInterrupt:
        logging.info("🛑 Arrêt du producteur par l'utilisateur.")
    finally:
        producer.close()
        logging.info("🔌 Producteur fermé.")

if __name__ == "__main__":
    main()
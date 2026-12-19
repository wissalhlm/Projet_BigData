import json, time, random
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

# Exemple de vols BTS mock (schéma aligné silver/bts_flights)
flights = [
    {
        "flight_id": "2026-12-09-AA-100-20261209",
        "flight_date": "2026-12-09",
        "year": 2026,
        "carrier_code": "AA",
        "carrier_dot_id": 19805,
        "flight_number": 100,
        "origin": "JFK",
        "dest": "LAX",
        "dep_time_block": "0800",
        "arr_time_block": "1100",
        "crs_dep_time": "0800",
        "crs_arr_time": "1100",
        "month": 12,
        "day_of_month": 9,
        "day_of_week": 3,
        "distance_miles": 2475.0,
        "distance_group": 6,
        "crs_elapsed_time_min": 360.0
    }
]

while True:
    for f in flights:
        # on ajoute un peu de variation pour avoir plusieurs lignes
        f["flight_number"] = random.randint(100, 999)
        producer.send("flight-events", f)
    producer.flush()
    print("✈️ 5 vols BTS envoyés dans flight-events")
    time.sleep(10)
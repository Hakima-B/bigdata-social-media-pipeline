import csv
import json
import time
import random
import os
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

CSV_PATH = "/opt/spark-data/social_media_events.csv"
if not os.path.exists(CSV_PATH):
    # Jeu complet absent : on utilise l'echantillon fourni dans le depot
    CSV_PATH = "/opt/spark-data/sample_social_media_events.csv"
TOPIC = "social_media_events"

def send_events():
    count = 0

    with open(CSV_PATH, "r") as f:
        reader = csv.DictReader(f)

        for row in reader:
            event = {
                "user_id": int(row["user_id"]),
                "timestamp": row["timestamp"],
                "platform": row["platform"],
                "action": row["action"],
                "session_id": int(row["session_id"]),
                "device": row["device"],
                "country": row["country"],
                "age_group": row["age_group"],
                "lifestyle": row["lifestyle"],
                "topic": row["topic"],
                "duration_sec": int(row["duration_sec"]),
                "sentiment": int(row["sentiment"])
            }

            producer.send(TOPIC, value=event)
            count += 1

            if count % 5000 == 0:
                print(f"[data-generator] {count} events envoyes...")
                producer.flush()

            time.sleep(random.uniform(0.01, 0.05))

    producer.flush()
    print(f"[data-generator] Termine : {count} events envoyes au total.")

if __name__ == "__main__":
    print(f"[data-generator] Lecture de {CSV_PATH}")
    print(f"[data-generator] Envoi vers le topic Kafka : {TOPIC}")
    send_events()

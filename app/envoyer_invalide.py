"""Exemple d'injection contrôlée pour vérifier le topic de rejets, sans API."""
import json
import os
from datetime import datetime, timezone

from confluent_kafka import Producer

prod = Producer({"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")})
message = {
    "station": "paris",
    "time": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    "temperature": 9999,  # volontairement impossible
    "vent": 5,
}
prod.produce("mesures", key=b"paris", value=json.dumps(message).encode("utf-8"))
if prod.flush(15):
    raise SystemExit("Erreur Kafka : message non envoyé")
print("Mesure volontairement invalide envoyée ; vérifier mesures_rejets et table rejet")

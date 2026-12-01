"""Producteur Kafka : mesure Open-Meteo actuelle ou simulation hors réseau."""
from __future__ import annotations

import argparse
import json
import logging
import math
import os
import time
from datetime import datetime, timezone

from confluent_kafka import Producer
from app.commun import lire_api, stations, valider_mesure

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
LOG = logging.getLogger(__name__)
URL = "https://api.open-meteo.com/v1/forecast"


def api_actuelle(lat, lon):
    payload = lire_api(URL, {
        "latitude": lat,
        "longitude": lon,
        "current": "temperature_2m,wind_speed_10m",
        "timezone": "GMT",  # réponses en UTC
        "wind_speed_unit": "kmh",
    })
    c = payload["current"]
    return {"time": c["time"], "temperature": c["temperature_2m"], "vent": c["wind_speed_10m"]}


def produire(simulation=False):
    prod = Producer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
        "acks": "all",
        "enable.idempotence": True,
    })
    rythme = float(os.getenv("SIMULATION_INTERVAL_SECONDS", "3") if simulation
                   else os.getenv("COLLECT_INTERVAL_SECONDS", "300"))
    n = 0
    lieux = stations()
    LOG.info("Producteur actif – topic mesures ; mode simulation=%s", simulation)

    while True:
        try:
            erreurs = []

            def confirmation(err, msg):
                if err is not None:
                    erreurs.append(str(err))

            maintenant = datetime.now(timezone.utc).isoformat(timespec="seconds")
            for i, (station, lat, lon) in enumerate(lieux):
                donnees = (
                    {"time": maintenant,
                     "temperature": round(13 + 7 * math.sin((n + i * 7) / 5), 2),
                     "vent": round(10 + 5 * abs(math.cos((n + i) / 4)), 2)}
                    if simulation else api_actuelle(lat, lon)
                )
                evt = valider_mesure({"station": station, **donnees})
                evt["simulation"] = simulation
                prod.produce("mesures", key=station.encode("utf-8"),
                             value=json.dumps(evt, ensure_ascii=False).encode("utf-8"),
                             on_delivery=confirmation)
            restant = prod.flush(15)
            if restant or erreurs:
                raise RuntimeError(f"Message(s) non confirmé(s) : {erreurs}, en attente={restant}")
            LOG.info("%d événement(s) publié(s) – %s", len(lieux), maintenant)
            n += 1
        except Exception:
            LOG.exception("Échec de collecte/publication ; un nouvel essai aura lieu au prochain cycle")
        time.sleep(rythme)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--simulation", action="store_true")
    options = parser.parse_args()
    produire(simulation=options.simulation or os.getenv("SIMULATION", "false").lower() == "true")

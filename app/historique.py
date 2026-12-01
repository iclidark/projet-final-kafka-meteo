"""Chargement historique : 31 jours, couche brute JSONL, reprise et ON CONFLICT.

Usage PyCharm / terminal : python -m app.historique [--simulation]
"""
from __future__ import annotations

import argparse
import json
import logging
import math
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

from app.commun import (
    connexion_pg, ecrire_mesure, ecrire_rejet, lire_api, maintenant_utc,
    stations, valider_mesure,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
LOG = logging.getLogger(__name__)
URL_HISTO = "https://archive-api.open-meteo.com/v1/archive"
BRUT = Path("data/raw")


def api_historique(lat, lon, debut, fin):
    return lire_api(URL_HISTO, {
        "latitude": lat,
        "longitude": lon,
        "start_date": debut.isoformat(),
        "end_date": fin.isoformat(),
        "hourly": "temperature_2m,wind_speed_10m",
        "timezone": "GMT",
        "wind_speed_unit": "kmh",
    })


def simuler_historique(station, debut, fin):
    """Données artificielles déterministes pour le test sans connexion Internet."""
    dates, temperatures, vents = [], [], []
    jour = debut
    i = 0
    while jour <= fin:
        for heure in range(24):
            t = datetime(jour.year, jour.month, jour.day, heure, tzinfo=timezone.utc)
            dates.append(t.strftime("%Y-%m-%dT%H:%M"))
            temperatures.append(round(12 + 6 * math.sin(i / 12) + (2 if station == "paris" else 0), 2))
            vents.append(round(12 + 7 * abs(math.sin(i / 10)), 2))
            i += 1
        jour += timedelta(days=1)
    return {"hourly": {"time": dates, "temperature_2m": temperatures, "wind_speed_10m": vents},
            "hourly_units": {"temperature_2m": "°C", "wind_speed_10m": "km/h"},
            "simulation": True}


def charger(simulation=False):
    BRUT.mkdir(parents=True, exist_ok=True)
    aujourd_hui = datetime.now(timezone.utc).date()
    fin = aujourd_hui - timedelta(days=1)
    premiere_date = fin - timedelta(days=30)  # 31 jours, au moins 30 demandés
    nombre = 0

    with connexion_pg() as conn:
        for station, lat, lon in stations():
            # Uniquement les données de l'historique, pas les événements live récents.
            with conn.cursor() as cur:
                cur.execute(
                    """SELECT max(horodatage) FROM mesure
                       WHERE station_id = %s AND source LIKE 'historique%%'""",
                    (station,),
                )
                derniere = cur.fetchone()[0]
            debut = max(premiere_date, (derniere.date() - timedelta(days=1)) if derniere else premiere_date)
            if debut > fin:
                continue
            LOG.info("Historique %s du %s au %s (simulation=%s)", station, debut, fin, simulation)
            payload = simuler_historique(station, debut, fin) if simulation else api_historique(lat, lon, debut, fin)

            # Couche brute : réponse API originale en un objet JSON par ligne, jamais modifiée.
            journal = BRUT / f"historique_{station}.jsonl"
            with journal.open("a", encoding="utf-8") as fp:
                fp.write(json.dumps({"station": station, "collecte_utc": maintenant_utc(),
                                     "reponse_api": payload}, ensure_ascii=False) + "\n")

            hourly = payload.get("hourly", {})
            temps = hourly.get("time", [])
            temperatures = hourly.get("temperature_2m", [])
            vents = hourly.get("wind_speed_10m", [])
            if not (len(temps) == len(temperatures) == len(vents)):
                raise ValueError(f"Tailles incohérentes dans la réponse API de {station}")
            with conn.transaction():
                for t, temperature, vent in zip(temps, temperatures, vents):
                    evt = {"station": station, "time": t, "temperature": temperature, "vent": vent}
                    try:
                        clean = valider_mesure(evt)
                    except (ValueError, TypeError) as exc:
                        ecrire_rejet(conn, "historique", evt, str(exc))
                    else:
                        ecrire_mesure(conn, clean, "historique_simulation" if simulation else "historique_api")
                        nombre += 1
    LOG.info("Terminé : %s mesures traitées, sans doublons grâce à la clé primaire.", nombre)


if __name__ == "__main__":
    args = argparse.ArgumentParser(description="Charge l'historique Open-Meteo")
    args.add_argument("--simulation", action="store_true", help="Historique artificiel hors réseau")
    opts = args.parse_args()
    charger(simulation=opts.simulation or os.getenv("SIMULATION", "false").lower() == "true")

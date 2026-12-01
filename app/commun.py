"""Utilitaires du pipeline météo : configuration, validation, API et PostgreSQL."""
from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import time
from datetime import datetime, timedelta, timezone

import psycopg
import requests
from dotenv import load_dotenv

load_dotenv()
LOG = logging.getLogger(__name__)


def stations():
    """Retourne les stations déclarées : (id, latitude, longitude)."""
    texte = os.getenv("STATIONS", "paris:48.8566:2.3522,lille:50.6292:3.0573")
    resultat = []
    for element in texte.split(","):
        nom, lat, lon = element.strip().split(":")
        resultat.append((nom, float(lat), float(lon)))
    return resultat


def connexion_pg():
    return psycopg.connect(
        host=os.getenv("PGHOST", "localhost"),
        port=int(os.getenv("PGPORT", "55432")),
        dbname=os.getenv("POSTGRES_DB", "meteo_projet"),
        user=os.getenv("POSTGRES_USER", "meteo"),
        password=os.environ["POSTGRES_PASSWORD"],
    )


def lire_api(url, params, essais=4):
    """Timeout et tentatives seulement pour erreurs temporaires (429 / 5xx)."""
    for tentative in range(essais):
        try:
            rep = requests.get(url, params=params, timeout=12)
            if rep.status_code == 429 or 500 <= rep.status_code <= 599:
                raise requests.HTTPError(f"HTTP temporaire {rep.status_code}", response=rep)
            rep.raise_for_status()
            return rep.json()
        except (requests.Timeout, requests.ConnectionError, requests.HTTPError) as exc:
            temporaire = not isinstance(exc, requests.HTTPError) or (
                exc.response is not None and (exc.response.status_code == 429 or exc.response.status_code >= 500)
            )
            if not temporaire or tentative == essais - 1:
                raise
            attente = 2 ** tentative
            LOG.warning("API momentanément indisponible : %s ; nouvel essai dans %ss", exc, attente)
            time.sleep(attente)
    raise RuntimeError("Impossible de joindre l'API")


def en_utc(valeur):
    """Interprète les dates sans fuseau comme UTC, car les appels API demandent timezone=GMT."""
    if not isinstance(valeur, str):
        raise ValueError("Horodatage absent ou non textuel")
    dt = datetime.fromisoformat(valeur.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def valider_mesure(obj):
    """Retourne la mesure normalisée ou signale précisément la donnée invalide."""
    if not isinstance(obj, dict):
        raise ValueError("L'événement n'est pas un objet JSON")
    station = obj.get("station")
    if not isinstance(station, str) or not station.strip():
        raise ValueError("Identifiant station manquant")
    dt = en_utc(obj.get("time"))
    if dt > datetime.now(timezone.utc) + timedelta(minutes=10):
        raise ValueError("Date trop future")
    if dt.year < 1940:
        raise ValueError("Date trop ancienne")
    try:
        if isinstance(obj.get("temperature"), bool) or isinstance(obj.get("vent"), bool):
            raise TypeError("booléen refusé")
        temp = float(obj["temperature"])
        vent = float(obj["vent"])
    except (KeyError, ValueError, TypeError) as exc:
        raise ValueError("Température ou vent absent / non numérique") from exc
    if not math.isfinite(temp) or not (-50 <= temp <= 60):
        raise ValueError("Température hors plage [-50, 60]")
    if not math.isfinite(vent) or not (0 <= vent <= 300):
        raise ValueError("Vitesse du vent hors plage [0, 300]")
    # Chaîne stable en UTC, pour comparer dans Redis les horodatages des événements.
    return {
        "station": station.strip(),
        "time": dt.isoformat(timespec="seconds"),
        "temperature": temp,
        "vent": vent,
    }


def ecrire_mesure(conn, obj, source):
    """Opération idempotente : une mesure est identifiée par station + timestamp."""
    with conn.cursor() as cur:
        cur.execute(
            """INSERT INTO mesure (station_id, horodatage, temperature_c, vent_kmh, source)
               VALUES (%s, %s, %s, %s, %s)
               ON CONFLICT (station_id, horodatage)
               DO UPDATE SET temperature_c = EXCLUDED.temperature_c,
                             vent_kmh = EXCLUDED.vent_kmh,
                             source = EXCLUDED.source""",
            (obj["station"], obj["time"], obj["temperature"], obj["vent"], source),
        )


def ecrire_rejet(conn, source, contenu, raison):
    brut = json.dumps(contenu, ensure_ascii=False, sort_keys=True, default=str)
    identifiant = hashlib.sha256((source + ":" + brut).encode("utf-8")).hexdigest()
    with conn.cursor() as cur:
        cur.execute(
            """INSERT INTO rejet(evenement_id, source, contenu, raison)
               VALUES (%s, %s, %s::jsonb, %s)
               ON CONFLICT (evenement_id) DO NOTHING""",
            (identifiant, source, brut, str(raison)),
        )


def maintenant_utc():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")

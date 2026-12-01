"""Consomme le topic mesures : PostgreSQL idempotent, Redis idempotent, offset manuel.

En cas de mesure invalide, écrit dans la table rejet et dans le topic mesures_rejets.
"""
from __future__ import annotations

import json
import logging
import os
import time

import redis
from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition
from app.commun import connexion_pg, ecrire_mesure, ecrire_rejet, valider_mesure

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
LOG = logging.getLogger(__name__)

# Le classement et la dernière valeur sont des SET / ZADD : pas d'INCR qui doublerait lors d'un rejeu.
# Lua empêche une vieille mesure de remplacer la plus récente après une reprise Kafka.
REDIS_LAST_WRITE = """
local ancienne = redis.call('GET', KEYS[1])
if ancienne then
  local ok, valeur = pcall(cjson.decode, ancienne)
  if ok and valeur['time'] ~= nil and tostring(valeur['time']) > ARGV[1] then
    return 0
  end
end
redis.call('SET', KEYS[1], ARGV[2])
redis.call('ZADD', KEYS[2], ARGV[3], ARGV[4])
return 1
"""


def publier_rejet(prod, raw, erreur):
    evenement = {"erreur": str(erreur), "message_original": raw, "source": "kafka:mesures"}
    problemes = []

    def confirmation(err, msg):
        if err is not None:
            problemes.append(str(err))

    prod.produce("mesures_rejets", value=json.dumps(evenement, ensure_ascii=False).encode(),
                 on_delivery=confirmation)
    restant = prod.flush(15)
    if restant or problemes:
        raise RuntimeError(f"Échec publication du rejet : {problemes}, restant={restant}")


def traiter(msg, pg, cache, prod):
    raw = msg.value().decode("utf-8", errors="replace") if msg.value() is not None else ""
    try:
        objet = json.loads(raw)
        mesure = valider_mesure(objet)
    except (ValueError, TypeError, json.JSONDecodeError) as exc:
        LOG.warning("Événement rejeté : %s", exc)
        with pg.transaction():
            ecrire_rejet(pg, "kafka:mesures", {"raw": raw}, str(exc))
        publier_rejet(prod, raw, exc)
        return

    # 1. Écriture durable PostgreSQL (répéter cette étape ne crée aucun doublon)
    with pg.transaction():
        ecrire_mesure(pg, mesure, "flux_simulation" if objet.get("simulation") else "flux_api")

    # 2. Vue rapide Redis, elle aussi idempotente et insensible aux messages plus anciens
    valeur = json.dumps(mesure, ensure_ascii=False)
    cache.eval(
        REDIS_LAST_WRITE,
        2,
        f"meteo:latest:{mesure['station']}", "meteo:temperatures",
        mesure["time"], valeur, mesure["temperature"], mesure["station"],
    )
    LOG.info("Traitée : %s %s %.1f°C", mesure["station"], mesure["time"], mesure["temperature"])


def boucle():
    serveurs = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
    conso = Consumer({
        "bootstrap.servers": serveurs,
        "group.id": "postgres_redis_meteo_v1",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    prod = Producer({"bootstrap.servers": serveurs, "acks": "all", "enable.idempotence": True})
    cache = redis.Redis(host=os.getenv("REDIS_HOST", "localhost"),
                        port=int(os.getenv("REDIS_PORT", "6380")), decode_responses=True)
    # autocommit=True pour que le bloc with transaction() représente une transaction autonome.
    pg = connexion_pg()
    pg.autocommit = True
    conso.subscribe(["mesures"])
    LOG.info("Consommateur démarré, groupe=%s", "postgres_redis_meteo_v1")
    try:
        while True:
            msg = conso.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                LOG.error("Kafka : %s", msg.error())
                continue
            try:
                traiter(msg, pg, cache, prod)
                # 3. Valider l'offset seulement après PostgreSQL + Redis ou le traitement du rejet.
                conso.commit(message=msg, asynchronous=False)
            except Exception:
                LOG.exception("Traitement échoué : offset NON validé, reprise possible")
                time.sleep(2)
                # Si Redis ou PostgreSQL est momentanément indisponible, laisser Kafka relire l'événement.
                # Repositionner correctement cette partition sur le message non validé.
                conso.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))
    finally:
        conso.close()
        pg.close()


if __name__ == "__main__":
    boucle()

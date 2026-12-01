"""Dashboard Streamlit : historique dans PostgreSQL et instantané dans Redis."""
from __future__ import annotations

import json
import os
from datetime import date, timedelta

import pandas as pd
import redis
import streamlit as st

from app.commun import connexion_pg, stations

st.set_page_config(page_title="Météo – Pipeline Kafka", page_icon="🌤️", layout="wide")
st.title("🌤️ Tableau de bord météo")
st.caption("Projet final – Open-Meteo → Python → Kafka → PostgreSQL / Redis → Streamlit")

stations_disponibles = [x[0] for x in stations()]
station = st.sidebar.selectbox("Ville / station", stations_disponibles)
if st.sidebar.button("Actualiser les données"):
    st.rerun()

vue_historique, vue_temps_reel = st.tabs(["📊 Historique (PostgreSQL)", "⚡ Temps réel (Redis)"])

with vue_historique:
    st.subheader(f"Historique des mesures – {station.title()}")
    depart = date.today() - timedelta(days=30)
    fin = date.today()
    periode = st.date_input("Période", value=(depart, fin), max_value=date.today())
    if len(periode) != 2:
        st.info("Sélectionne une date de début et une date de fin.")
    else:
        d1, d2 = periode
        try:
            with connexion_pg() as pg:
                with pg.cursor() as cur:
                    cur.execute(
                        """SELECT horodatage, temperature_c, vent_kmh, source
                           FROM mesure WHERE station_id = %s
                             AND horodatage >= %s::date
                             AND horodatage < (%s::date + interval '1 day')
                           ORDER BY horodatage ASC""",
                        (station, d1, d2),
                    )
                    lignes = cur.fetchall()
            if not lignes:
                st.warning("Aucune mesure disponible dans cette période : vérifier le chargement historique.")
            else:
                df = pd.DataFrame(lignes, columns=["Horodatage UTC", "Température °C", "Vent km/h", "Source"])
                st.metric("Mesures disponibles", f"{len(df):,}".replace(",", " "))
                st.line_chart(df.set_index("Horodatage UTC")[["Température °C"]])
                st.line_chart(df.set_index("Horodatage UTC")[["Vent km/h"]])
                st.dataframe(df.tail(40).iloc[::-1], use_container_width=True, hide_index=True)
        except Exception as exc:
            st.error(f"PostgreSQL indisponible : {exc}")

with vue_temps_reel:
    st.subheader(f"Dernière mesure reçue – {station.title()}")
    try:
        cache = redis.Redis(host=os.getenv("REDIS_HOST", "localhost"),
                            port=int(os.getenv("REDIS_PORT", "6380")), decode_responses=True,
                            socket_timeout=5)
        dernier_brut = cache.get(f"meteo:latest:{station}")
        if dernier_brut:
            derniere = json.loads(dernier_brut)
            c1, c2 = st.columns(2)
            c1.metric("Température", f"{derniere['temperature']:.1f} °C")
            c2.metric("Vitesse du vent", f"{derniere['vent']:.1f} km/h")
            st.caption(f"Horodatage de la mesure (UTC) : {derniere['time']}")
        else:
            st.info("Aucun événement reçu : vérifie que le producteur et le consommateur sont lancés.")
        classement = cache.zrevrange("meteo:temperatures", 0, -1, withscores=True)
        if classement:
            st.subheader("Classement actuel des températures par ville")
            df = pd.DataFrame(classement, columns=["Station", "Température °C"])
            st.bar_chart(df.set_index("Station"))
    except Exception as exc:
        st.error(f"Redis indisponible : {exc}")

# Architecture technique (séance 7, « L’architecture du projet »)

```mermaid
flowchart LR
    A[API Open-Meteo historique] --> H[Python historique : lot 31 jours]
    H --> RAW[(JSON Lines bruts)]
    H --> V[Validation / UTC / dédoublonnage]
    V -->|Mesures valides - UPSERT| PG[(PostgreSQL)]
    V -->|Mesures invalides| RJ[(Table rejet)]

    LIVE[API Open-Meteo actuelle] --> P[Python producteur toutes les 5 min]
    SIM[Simulation hors réseau] -.-> P
    P -->|Clé station| K[[Kafka : topic mesures]]
    K --> C[Python consommateur]
    C -->|UPSERT idempotent| PG
    C -->|Dernière valeur / ZADD| R[(Redis)]
    C -->|Messages invalides + raison| KR[[Kafka : mesures_rejets]]
    C -->|Journal des rejets| RJ
    PG --> D[Streamlit : historique]
    R --> D2[Streamlit : instantané]
```

Cette architecture reprend les trois circuits du cours : **lots**, **flux** et **rejets**. Kafka est utilisé pour les nouvelles mesures ; le traitement historique est directement chargé dans PostgreSQL après mise en qualité.

## Événement Kafka (JSON)

```json
{
  "station": "paris",
  "time": "2026-12-01T12:15:00+00:00",
  "temperature": 9.2,
  "vent": 13.4,
  "simulation": false
}
```

La clé Kafka est `paris` : tous ses événements vont dans la même partition, ce qui conserve leur ordre de publication. Les valeurs sont exprimées en °C et km/h, et les dates en UTC ISO 8601.

## Chemins de connexion

| Service | Depuis les conteneurs | Depuis Windows / PyCharm |
|---|---|---|
| Kafka | `kafka:29092` | `localhost:19092` |
| Redis | `redis:6379` | `localhost:6380` |
| PostgreSQL | `postgres:5432` | `localhost:55432` |
| Streamlit | `streamlit:8501` | `http://localhost:8501` |

Le panneau d'administration pgAdmin 4 installé sur Windows accède à `localhost:55432`. Il n'est pas nécessaire de faire tourner le serveur PostgreSQL Windows pour ce projet.

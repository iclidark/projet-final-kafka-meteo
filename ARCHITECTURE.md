# ARCHITECTURE — Projet final V3

## 1. Vue d'ensemble

Le projet implémente les **trois circuits** demandés par l’énoncé : **historique par lots**, **flux quasi temps réel** et **gestion des rejets**. Les deux sources de restitution sont distinctes : **PostgreSQL pour l’historique** et **Redis pour les dernières mesures**.

```mermaid
flowchart TD
  APIH[Open-Meteo : API historique] --> H[Python historique.py : lots 31 jours]
  H --> RAW[(data/raw : JSON Lines bruts)]
  H --> VH[Contrôle types, valeurs, horodatages UTC]
  VH -->|Valides : UPSERT| PG[(PostgreSQL : mesure)]
  VH -->|Invalides et raison| RJ[(PostgreSQL : rejet)]

  APIC[Open-Meteo : API actuelle] --> P[Python producteur.py : toutes les 5 min]
  SIM[Mode simulation sans réseau] -.-> P
  P -->|Topic mesures ; clé station| K[[Kafka : mesures]]
  K --> C[Python consommateur.py]
  C -->|Validation puis UPSERT| PG
  C -->|Dernière valeur SET, classement ZADD| R[(Redis)]
  C -->|Message invalide + raison| KR[[Kafka : mesures_rejets]]
  C -->|Rejet SQL| RJ
  PG --> DASH[Streamlit : historique et filtres]
  R --> DASH2[Streamlit : temps réel et classement]
```

## 2. Responsabilité des composants

| Composant | Entrée | Traitement | Sortie |
|---|---|---|---|
| `app/historique.py` | API historique Open-Meteo | Extraction 31 jours, JSONL brut, validation, reprise incrémentale | `mesure` ou `rejet` (PostgreSQL) |
| `app/producteur.py` | API actuelle / simulation | Deux stations, timeout HTTP et nouvelles tentatives, sérialisation JSON | Kafka `mesures` |
| Kafka (KRaft, 1 nœud) | Événements par station | Transport durable et offsets | Consommateur |
| `app/consommateur.py` | Kafka `mesures` | Validation, UPSERT, Redis, commit offset manuel | PostgreSQL, Redis, `mesures_rejets` |
| PostgreSQL | Mesures et rejets | Historisation avec clé primaire et contrôles | Historique Streamlit, analyses pgAdmin 4 |
| Redis | Dernières mesures valides | `SET` et `ZADD` conditionnels | Vue instantanée Streamlit |
| `app/tableau_de_bord.py` | PostgreSQL et Redis | Graphiques, métriques, sélection des stations | Interface web `localhost:8501` |

## 3. Format d’un événement Kafka

Exemple de structure (les valeurs sont illustratives) :

```json
{
  "station": "paris",
  "time": "2026-12-01T15:00:00+00:00",
  "temperature": 6.7,
  "vent": 9.7,
  "simulation": false
}
```

- **Clé Kafka** : `station` (paris/lille). Cela maintient l’ordre **par station au sein d’une partition**.
- **Timestamp** : ISO 8601 en UTC, distinct de l’heure de collecte/republication.
- **Unités** : température en °C, vent en km/h.
- **Source persistée** : `historique_api`, `historique_simulation`, `flux_api` ou `flux_simulation` selon le chemin et le mode.

## 4. Données et cohérence

**PostgreSQL** contient la table `mesure` avec clé primaire `(station_id, horodatage)` et la table `rejet` avec raison, contenu brut JSONB et identifiant de rejet unique. Un événement répété peut conduire à un `DO UPDATE` sans ajouter de ligne. Cela ne garantit pas la conservation de chaque tentative de collecte : `recu_le` est une heure d’insertion qui n’est pas mise à jour par l’UPSERT actuel. Pour observer les appels API toutes les cinq minutes, utiliser les **logs du producteur**.

**Redis** contient `meteo:latest:paris`, `meteo:latest:lille` et le sorted set `meteo:temperatures`. Le code Lua compare l’horodatage de l’observation avant remplacement pour éviter qu’un événement ancien écrase l’état courant. Le classement reflète donc la **dernière observation acceptée par station**, pas un historique.

**Reprise après panne** : le consommateur écrit PostgreSQL puis Redis avant `commit` de l’offset Kafka. Si un message est relu, les mises à jour sont idempotentes. Une coupure entre SQL et Redis peut créer une incohérence momentanée, résorbée par la relecture. La publication du topic `mesures_rejets` n’est pas atomique avec le commit d’offset ; une republication peut donc créer des doublons dans ce topic.

## 5. Connexions et exécution Docker

| Service | Depuis les autres conteneurs | Depuis Windows |
|---|---|---|
| Kafka | `kafka:29092` | `localhost:19092` |
| Redis | `redis:6379` | `localhost:6380` |
| PostgreSQL | `postgres:5432` | `localhost:55432` |
| Streamlit | `streamlit:8501` | `http://localhost:8501` |

L’image Python repose sur `python:3.12-slim`. La stack inclut les services permanents `postgres`, `redis`, `kafka`, `producteur`, `consommateur`, `streamlit` et les services ponctuels `topics`, `historique`. Le démarrage se fait avec `docker compose up --build -d` après création du fichier privé `.env`.

**Développement solo** : les fichiers ont été intégrés et testés avec PyCharm (code et Docker) et pgAdmin 4 (inspection de PostgreSQL). Le mode réel `SIMULATION=false` interroge Open-Meteo ; `SIMULATION=true` fournit un flux artificiel pour la correction sans Internet.

## 6. Limites et améliorations envisagées

- Déploiement de démonstration **un seul broker Kafka**, sans haute disponibilité de production.
- Observations de l’API météo renouvelées selon la source, **pas nécessairement toutes les cinq minutes**.
- `recu_le` ne constitue pas un journal de toutes les collectes ayant renvoyé la même observation.
- Une preuve de clone neuf, de test de relecture d’événement et des tests unitaires exécutés doit être jointe si disponible.
- Amélioration possible : afficher dans Streamlit l’heure de publication/collecte séparément de l’heure de mesure, avec un indicateur de fraîcheur.

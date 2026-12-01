# Projet final V3 — Pipeline météo Open-Meteo

**Master 1 IASI — Bases de Données Relationnelles et NoSQL — 2026–2027**  
**Réalisation : individuelle (autorisation de l’enseignant à confirmer)**  
**Dépôt :** [projet-final-kafka-meteo](https://github.com/iclidark/projet-final-kafka-meteo) (privé)  
**Version prévue :** `v1.0` — **rendu : 15 décembre 2026, 23 h 59**

## Présentation

Le projet collecte des mesures météorologiques pour **Paris** et **Lille** depuis l’API publique **Open-Meteo**. Les données historiques sont chargées par lots dans PostgreSQL ; les nouvelles observations sont diffusées par un **producteur Python** dans **Apache Kafka**, puis traitées par un **consommateur Python** qui écrit dans **PostgreSQL** et **Redis**. Un tableau de bord **Streamlit** expose une vue historique et une vue des dernières mesures.

Données : température à 2 m (°C), vitesse du vent à 10 m (km/h), station et horodatage UTC. Aucune donnée personnelle. L’architecture détaillée se trouve dans [`ARCHITECTURE.md`](ARCHITECTURE.md) ; les preuves et procédures de vérification dans [`TESTS.md`](TESTS.md).

## Démarrer depuis zéro (Windows / PyCharm + Docker Desktop)

**Prérequis :** Git, Docker Desktop fonctionnel. Python/PyCharm et pgAdmin 4 sont utiles pour le développement et l’inspection, mais ne sont pas indispensables au fonctionnement de la stack Docker.

```powershell
# Après clonage : à faire UNE seule fois
Copy-Item .env.example .env
# Modifier ensuite POSTGRES_PASSWORD dans .env avant le lancement.

# Démarrage de tous les services (une commande)
docker compose up --build -d

# Vérifications
docker compose ps -a
docker compose logs --tail 30 historique producteur consommateur
```

- **Tableau de bord :** <http://localhost:8501>.
- **Base PostgreSQL sous pgAdmin 4 :** `localhost:55432`, base `meteo_projet`, utilisateur `meteo`, mot de passe de `.env`.
- **Kafka :** `localhost:19092` ; **Redis :** `localhost:6380` (accès depuis Windows).
- Les conteneurs `historique` et `topics` sont des **tâches ponctuelles** : `Exited (0)` signifie qu’ils ont terminé normalement.
- `.env.example` démarre en **mode simulation**, avec deux événements toutes les 3 secondes environ. Le mode simulation fonctionne sans accès à Open-Meteo, une fois les images Docker disponibles.
- Pour la collecte réelle : définir `SIMULATION=false` dans `.env`, puis recréer le producteur pour lui transmettre la nouvelle variable :

```powershell
docker compose up -d --force-recreate --no-deps producteur
# Contrôle de la variable transmise au conteneur
docker compose exec producteur python -c "import os; print(os.getenv('SIMULATION'))"
```

**Ne pas utiliser `docker compose down -v`** : cette commande supprime les volumes et donc les données persistantes. Arrêt simple : `docker compose down`.

## Cadrage et modélisation

### API et fréquence

- **Historique :** <https://archive-api.open-meteo.com/v1/archive> avec `hourly=temperature_2m,wind_speed_10m` et `timezone=GMT`.
- **Mesures actuelles :** <https://api.open-meteo.com/v1/forecast> avec `current=temperature_2m,wind_speed_10m` et `timezone=GMT`.
- **Stations :** `paris` (48.8566, 2.3522) et `lille` (50.6292, 3.0573), personnalisables avec `STATIONS`.
- **Fréquence d'interrogation :** `COLLECT_INTERVAL_SECONDS=300`, soit **une collecte toutes les 5 minutes**. **Ce n’est pas la fréquence de renouvellement des valeurs météo** : les variables actuelles sont proposées à une résolution pouvant être de 15 minutes, et leur renouvellement dépend du modèle et de l’API. Il est donc normal que plusieurs collectes retournent la même observation.
- **Limites :** accès HTTP soumis à la disponibilité et aux limites d’utilisation/quotas d’Open-Meteo ; ne pas multiplier inutilement les requêtes. Les erreurs 429 et 5xx déclenchent des tentatives avec délai, et les requêtes ont un timeout. Voir la [documentation Open-Meteo](https://open-meteo.com/en/docs) et ses [conditions d’utilisation](https://open-meteo.com/en/terms).

### PostgreSQL : schéma et clé naturelle

La clé naturelle de la mesure est **`(station_id, horodatage)`** : une seule observation par station et par instant. Le fichier `sql/init.sql` crée les tables suivantes :

```sql
CREATE TABLE IF NOT EXISTS mesure (
    station_id       TEXT NOT NULL,
    horodatage       TIMESTAMPTZ NOT NULL,
    temperature_c    DOUBLE PRECISION NOT NULL CHECK (temperature_c BETWEEN -50 AND 60),
    vent_kmh         DOUBLE PRECISION NOT NULL CHECK (vent_kmh BETWEEN 0 AND 300),
    source           TEXT NOT NULL,
    recu_le          TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (station_id, horodatage)
);
CREATE INDEX IF NOT EXISTS idx_mesure_date ON mesure(horodatage DESC);
CREATE TABLE IF NOT EXISTS rejet (
    id              BIGSERIAL PRIMARY KEY,
    evenement_id    TEXT NOT NULL UNIQUE,
    recu_le         TIMESTAMPTZ NOT NULL DEFAULT now(),
    source          TEXT NOT NULL,
    contenu         JSONB NOT NULL,
    raison          TEXT NOT NULL
);
```

Les insertions de mesures passent par **`INSERT ... ON CONFLICT (station_id, horodatage) DO UPDATE`**. Les rejets sont dédoublonnés avec un identifiant SHA-256 du contenu et de sa source.

### Kafka : événements, clé et topics

- Topic **`mesures`** : les observations valides ou à valider.
- Topic **`mesures_rejets`** : les messages invalides et leur raison.
- Clé Kafka = **identifiant de station** (`paris` ou `lille`). Une station reste dans la même partition, ce qui conserve **l’ordre de publication de ses événements** à l’intérieur de cette partition.
- Producteur configuré avec `acks=all` et idempotence ; consommateur avec `enable.auto.commit=False` et validation manuelle de l’offset après les écritures.

### Redis : structures choisies

- **String** `meteo:latest:<station>` : dernière mesure normalisée en JSON (température, vent, horodatage).
- **Sorted set** `meteo:temperatures` : station comme membre et température comme score, pour le classement.

Le consommateur utilise un script Lua qui **n’écrase pas une mesure récente par une plus ancienne**. Les opérations `SET`/`ZADD` ne comptabilisent pas deux fois un événement relu.

## Traitement par lots (historique)

`app/historique.py` récupère **31 jours** (J-31 à J-1), une observation **horaire** par station : au lancement du 1er décembre 2026, **744 mesures par ville**, soit **1 488 mesures** pour Paris et Lille. Les réponses API d’origine sont conservées dans `data/raw/historique_<station>.jsonl`, une réponse brute par ligne JSON. Elles ne sont pas versionnées dans Git.

Le pipeline nettoie les types, les unités, les dates UTC et les valeurs manquantes/hors limites. Les événements valides sont insérés par UPSERT ; les autres vont dans `rejet`. La reprise lit le dernier horodatage historique chargé et relit un jour de chevauchement pour assurer un chargement incrémental sans doublon. Le mode simulation permet un historique artificiel pour les tests, clairement identifié par la source `historique_simulation`.

**Attention :** en passant de l’historique simulé à l’historique réel, la reprise incrémentale ne remplace pas automatiquement les 31 jours simulés ; il faut organiser un rechargement complet si ces valeurs artificielles avaient déjà été insérées.

## Flux quasi temps réel et gestion des pannes

`app/producteur.py` interroge périodiquement Open-Meteo, valide les valeurs, puis publie deux messages JSON (Paris et Lille) avec leurs clés Kafka. Le mode `SIMULATION=true` génère un flux artificiel sans Internet.

`app/consommateur.py` lit `mesures`, valide l’événement, écrit d’abord en PostgreSQL, actualise ensuite Redis, puis valide l’offset. En cas de panne **avant validation de l’offset**, Kafka peut relire le même message : l’UPSERT PostgreSQL et les opérations Redis évitent les doublons logiques. La livraison est donc **au moins une fois**, avec traitements idempotents, et non une transaction atomique globale.

Pour un message invalide : insertion de la raison dans la table `rejet`, puis publication dans `mesures_rejets`, sans arrêt du consommateur. Une panne entre la publication et la validation de l’offset peut créer un doublon dans le **topic** de rejets : c’est une limite connue.

## Restitution Streamlit

- **Onglet Historique (PostgreSQL)** : choix Paris/Lille, plage de dates, courbes température/vent et tableau des mesures.
- **Onglet Temps réel (Redis)** : dernière température/vent, horodatage de l’**observation météo**, classement des températures des stations.
- Le bouton « Actualiser les données » relit PostgreSQL/Redis ; **il ne déclenche pas une nouvelle requête API**. Les mêmes valeurs peuvent rester affichées entre deux actualisations.

## Structure du dépôt

| Chemin | Rôle |
|---|---|
| `app/commun.py` | Configuration, validation, accès Open-Meteo et SQL |
| `app/historique.py` | Couche brute et chargement historique |
| `app/producteur.py` | Collecte périodique et publication Kafka |
| `app/consommateur.py` | Kafka → PostgreSQL / Redis / topic des rejets |
| `app/tableau_de_bord.py` | Interface Streamlit |
| `app/envoyer_invalide.py` | Injection d’un événement volontairement invalide |
| `sql/init.sql` | Tables PostgreSQL et contraintes |
| `tests/test_validation.py` | Tests unitaires de validation |
| `docker-compose.yml`, `Dockerfile` | Déploiement et orchestration |
| `ARCHITECTURE.md`, `TESTS.md` | Architecture, commandes et résultats |

## Tests et éléments observés

Les captures du 1er décembre 2026 montrent : **744 mesures historiques `historique_api` par station**, une recherche de doublons retournant **0 ligne**, un rejet PostgreSQL pour température hors plage et **1 message** dans `mesures_rejets`, un redémarrage du consommateur, les deux onglets Streamlit fonctionnels et quatre publications successives à **14:52, 14:57, 15:02 et 15:07**. Des mesures `flux_api` sont visibles en base. Les tests de **clone neuf** et de **pytest** restent à effectuer/documenter si ce n’est pas déjà fait. Détails et commandes dans [`TESTS.md`](TESTS.md).

## Répartition du travail et usage de l’IA

**Un seul développeur** a pris en charge le projet : cadrage, intégration et configuration, collecte, Kafka, PostgreSQL, Redis, interface, tests et documentation. **L’énoncé prévoit un binôme ; l’accord écrit de l’enseignant pour un rendu individuel reste à obtenir.** Il n’y a pas de second contributeur fictif.

**IA générative utilisée** comme assistance à la conception de la structure initiale du projet, à la rédaction de code et à la documentation, ainsi qu’au diagnostic d’erreurs. Le fonctionnement a ensuite été vérifié dans Docker, pgAdmin 4, PyCharm et Streamlit ; toute affirmation de test dans ce README renvoie à un résultat observable.

## Rendu, sécurité et version

Dépôt **privé**, enseignant invité comme collaborateur avant l’échéance, puis **tag `v1.0` poussé** une fois les vérifications terminées. Ne jamais inclure `.env`, les mots de passe, les fichiers de mesures brutes ou `.venv` dans Git. Avant la création du tag : vérifier `git ls-files .env`, `git log --all -- .env`, les tests et `git status`.

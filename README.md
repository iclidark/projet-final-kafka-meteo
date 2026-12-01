# Projet final – Intégration de données et Apache Kafka (individuel)

Pipeline de données météo avec **Python, Apache Kafka, PostgreSQL, Redis et Streamlit**. Basé sur le sujet *Projet final V3* et le schéma « L'architecture du projet » du cours d'intégration. Travail réalisé individuellement (à faire valider par l'enseignant, car l'énoncé prévoit un binôme).

## Démarrer depuis zéro (Windows + Docker Desktop)

1. Ouvrir ce dossier avec **PyCharm** ; lancer **Docker Desktop**.
2. Dans le terminal PowerShell, depuis ce dossier : `Copy-Item .env.example .env`. Ouvrir `.env` et remplacer `POSTGRES_PASSWORD` par un mot de passe de développement personnel. Ne jamais publier `.env`.
3. Lancer **une seule commande** : `docker compose up --build -d` (ou `docker compose up --build` pour voir les logs). Les images et les bibliothèques Python sont téléchargées automatiquement. Les services `historique` et `topics` sont des tâches finies : leur état `Exited (0)` est normal.
4. Vérifier : `docker compose ps -a` puis `docker compose logs --tail 40 historique producteur consommateur`.
5. Ouvrir le tableau de bord : **http://localhost:8501**. Le mode simulation est activé dans `.env.example` pour fonctionner immédiatement **sans connexion réseau**.
6. Pour utiliser de vraies mesures Open-Meteo : changer `SIMULATION=false` dans `.env`, puis `docker compose up --build -d --force-recreate` (ou redémarrer les services avec `docker compose up --build -d`). Recharger l'historique : `docker compose run --rm historique`.

**Ports sur Windows** : Kafka `localhost:19092`, Redis `localhost:6380`, PostgreSQL `localhost:55432`, Streamlit `localhost:8501`. Les ports inhabituels évitent les conflits avec tes anciens TP (PostgreSQL 5432/5433, Redis 6379).

**pgAdmin 4** : `Register > Server` ; *Host* `localhost`, *Port* `55432`, *Maintenance database* et *Database* : valeur de `POSTGRES_DB` (`meteo_projet`), *Username* : `POSTGRES_USER` (`meteo`), *Password* : valeur dans `.env`. Cette instance PostgreSQL Docker est **indépendante** de toute autre base déjà visible dans pgAdmin.

**Dans PyCharm** : ouvrir ce dossier comme projet, sélectionner Python 3.11+ ; pour exécuter des scripts hors Docker, créer un environnement virtuel puis `python -m pip install -r requirements.txt` et lancer `python -m app.historique --simulation`, `python -m app.producteur --simulation` ou `python -m app.consommateur`. `python-dotenv` charge `.env` quand le répertoire de travail est la racine du projet. Les services Docker doivent rester actifs. Pour le rendu, privilégier **la stack conteneurisée**, sans démarrer une deuxième copie de chaque script dans PyCharm.

## Cadrage

- **API** : [Open-Meteo Forecast API](https://open-meteo.com/en/docs) (`https://api.open-meteo.com/v1/forecast`) et [Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api) (`https://archive-api.open-meteo.com/v1/archive`). Données : température à 2 m (°C), vent à 10 m (km/h). API gratuite sans clé pour usage non commercial ; limites de débit et d'usage selon [documentation officielle](https://open-meteo.com/en/terms). Collecte actuelle toutes les 300 secondes (configurable) ; les valeurs `current` ont une résolution de l'ordre de 15 minutes et la fréquence de renouvellement réelle varie selon les modèles météo. La collecte toutes les 5 minutes ne signifie **pas** que les données changent toutes les 5 minutes.
- **Stations** : `paris` (48.8566, 2.3522) et `lille` (50.6292, 3.0573), personnalisables via `STATIONS` dans `.env`. Aucune donnée personnelle.
- **Clé naturelle** : `(station_id, horodatage)` dans PostgreSQL ; contrainte `PRIMARY KEY`. Rejouer une mesure provoque `ON CONFLICT DO UPDATE` au lieu d'un doublon.
- **Schéma SQL** : `sql/init.sql` crée `mesure` avec horodatage UTC `timestamptz`, bornes `CHECK` et table `rejet` avec contenu brut `jsonb` et raison. Dans pgAdmin : `SELECT station_id, count(*) FROM mesure GROUP BY station_id;` et `SELECT * FROM rejet ORDER BY recu_le DESC;`.
- **Clé Kafka** : identifiant de station (`paris`, `lille`). Ainsi, à nombre de partitions fixé, les événements d'une station restent dans une partition et conservent leur ordre de publication. Les topics sont `mesures` et `mesures_rejets`.
- **Redis** : `meteo:latest:<station>` = JSON de la dernière mesure de chaque station (STRING) ; `meteo:temperatures` = sorted set `station → température`. Opérations `SET`/`ZADD` conditionnelles, donc sans compteur qui augmenterait deux fois lors d'un rejeu.

## Historique (lots)

`app/historique.py` charge **31 jours** (du jour J-31 au jour J-1) ; sauvegarde chaque réponse brute en JSON Lines dans `data/raw/historique_<station>.jsonl`, conserve le champ `reponse_api` d'origine et la date de collecte, puis valide les mesures (types, UTC, bornes et valeurs manquantes). Les invalides vont dans `rejet`. L'historique est incrémental : la prochaine exécution repart de la dernière date historique chargée, avec **un jour de chevauchement**. L'UPSERT PostgreSQL absorbe les doublons. Les fichiers bruts ne sont pas suivis dans Git.

Vérifier l'absence de doublons après deux exécutions :

```powershell
docker compose run --rm historique
docker compose run --rm historique
docker compose exec postgres psql -U meteo -d meteo_projet -c "SELECT station_id, count(*) FROM mesure GROUP BY station_id;"
```

(Remplacer `meteo` / `meteo_projet` si tu modifies `.env`.) En mode simulation, 31 jours × 24 heures × 2 stations produisent initialement **1 488 mesures**. Les données de simulation sont **artificielles** ; pour satisfaire l'exigence de **données réelles**, exécuter aussi le mode Open-Meteo (`SIMULATION=false`) avant le rendu et conserver les preuves du chargement réel.

## Flux quasi temps réel et résilience

`app/producteur.py` interroge Open-Meteo toutes les 5 minutes avec un timeout et des nouvelles tentatives sur HTTP 429 et 5xx ; envoie les mesures dans Kafka avec `acks=all` et producteur idempotent. `--simulation` (ou `SIMULATION=true`) génère une mesure toutes les 3 secondes, sans Internet. Le consommateur (`app/consommateur.py`) valide les événements, les écrit en PostgreSQL par `INSERT ... ON CONFLICT`, met à jour Redis (dernière mesure uniquement si timestamp plus récent, et classement) **puis seulement valide l'offset Kafka**.

Une panne entre écriture SQL et validation de l'offset peut provoquer une relecture. PostgreSQL absorbe le doublon avec sa clé primaire et les données Redis sont des remplacements idempotents : pas de `INCR` incontrôlé. Les événements invalides sont enregistrés dans la table `rejet` et publiés dans le topic `mesures_rejets` sans bloquer la consommation normale. La table de rejets évite les doublons via un identifiant SHA-256 du contenu brut. Comme la publication vers le topic de rejets et la validation de l'offset ne sont pas atomiques, **le topic de rejets peut néanmoins recevoir le même message deux fois en cas de panne** ; c'est une limite à expliquer au correcteur.

Test d'invalidation (sans API) :

```powershell
docker compose exec producteur python -m app.envoyer_invalide
docker compose exec postgres psql -U meteo -d meteo_projet -c "SELECT source, raison FROM rejet ORDER BY recu_le DESC LIMIT 5;"
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic mesures_rejets --from-beginning --timeout-ms 5000
```

## Restitution Streamlit

Deux onglets : (1) **Historique** : graphique et tableau depuis PostgreSQL avec filtre de dates ; (2) **Temps réel** : dernière température/vent et classement des températures depuis Redis. Les vues utilisent délibérément deux sources distinctes, conformément à l'énoncé.

## Structure et qualité

- `docker-compose.yml` : tous les services ; `Dockerfile` / `requirements.txt` : image Python commune.
- `app/commun.py` : configuration API, validation, connexion SQL et écriture idempotente.
- `app/historique.py`, `app/producteur.py`, `app/consommateur.py`, `app/tableau_de_bord.py` : traitements métier.
- `app/envoyer_invalide.py` : test de bout en bout des rejets.
- `sql/init.sql` : schéma relationnel ; `tests/test_validation.py` : tests `pytest` (`python -m pytest -q`).

**Répartition du travail :** projet réalisé intégralement par une personne : architecture, collecte, Kafka, PostgreSQL, Redis, interface, tests et documentation. L'accord de l'enseignant pour un rendu individuel doit être confirmé. **IA générative :** assistance utilisée pour élaborer la structure du projet, proposer le code de départ et la documentation ; les scripts doivent être testés, compris et, si nécessaire, corrigés par l'étudiant avant soumission.

**Dépôt privé et secrets :** ne pas committer `.env`, les mots de passe, les fichiers de données brutes ou les dossiers `.venv`. L'enseignant doit être invité sur le dépôt avant l'échéance ; créer une étiquette Git `v1.0` au rendu final.

**Arrêt** : `docker compose down` (conserve les volumes). Ne pas utiliser `docker compose down -v` sauf si tu veux **effacer définitivement** les données du projet.

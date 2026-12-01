# TESTS — Projet final V3

**État du 1er décembre 2026.** Ce fichier distingue **les résultats effectivement montrés dans les captures** des vérifications qui restent à faire. Ne pas marquer un test comme validé si aucune preuve n’a été observée.

## 1. Bilan de vérification

| Test | Résultat observé / attendu | Statut |
|---|---|---|
| Historique réel sur 31 jours | `historique_api` : Paris **744**, Lille **744**, du 31/10 au 30/11 | **Observé** |
| Absence de doublons `(station_id, horodatage)` | Requête `HAVING COUNT(*) > 1` : **0 ligne** | **Observé** |
| Collecte continue réelle Open-Meteo | `SIMULATION=false` et publications à 14:52:37, 14:57:37, 15:02:37, 15:07:38 | **Observé** |
| Kafka → PostgreSQL | Lignes `flux_api` : Paris à 14:30, 14:45 et 15:00 UTC ; valeurs reçues | **Observé** |
| Kafka → Redis → Streamlit | Dernières température/vent et classement visibles dans l’onglet « Temps réel » | **Observé** |
| Rejet SQL | Une mesure à température `9999` rejetée, avec raison « hors plage » | **Observé** |
| Topic Kafka de rejets | `mesures_rejets` : lecture d’**un message** contenant l’erreur | **Observé** |
| Restart Docker | Services permanents remontés après `down` / `up`; historique et topics terminés avec code 0 | **Observé** |
| Tests unitaires pytest | `tests/test_validation.py` contient 3 tests | **À exécuter/documenter** |
| Relance de l’historique sans doublons | Protection par UPSERT en code ; seconde exécution complète non documentée dans les captures | **À exécuter/documenter** |
| Clone neuf + Compose | Vérification demandée explicitement dans le sujet | **À exécuter/documenter** |
| Audit des secrets et autorisation solo | `.env` ignoré par le modèle, vérification Git complète et accord enseignant non prouvés | **À finaliser** |

## 2. Tests réalisables sous PyCharm (PowerShell)

Se placer à la racine du dépôt. Ne jamais copier le mot de passe `.env` dans une capture.

### T1. État de la stack

```powershell
docker compose ps -a
```

**Attendu :** Kafka, PostgreSQL, Redis, producteur, consommateur et Streamlit en exécution. `historique` et `topics` peuvent être `Exited (0)`.

### T2. Tests unitaires

```powershell
python -m pip install -r requirements.txt
python -m pytest -q
```

**Attendu :** 3 tests de validation réussis, si l’environnement local est correctement configuré. Reporter le résultat réel et conserver une capture.

### T3. Historique et sources dans pgAdmin 4

```sql
SELECT station_id, source, COUNT(*) AS nb_mesures,
       MIN(horodatage) AS debut, MAX(horodatage) AS fin
FROM mesure
GROUP BY station_id, source
ORDER BY station_id, source;
```

**Observé au 1er décembre :** 744 valeurs `historique_api` pour chacune des deux stations. Les nombres `flux_api` et `flux_simulation` évoluent.

### T4. Doublons

```sql
SELECT station_id, horodatage, COUNT(*) AS nombre
FROM mesure
GROUP BY station_id, horodatage
HAVING COUNT(*) > 1;
```

**Observé :** 0 ligne. La clé primaire impose l’unicité. Pour démontrer le rejeu, lancer une seconde fois le chargement historique, puis constater que le total des mesures de même date/source n’augmente pas artificiellement :

```powershell
docker compose run --rm -e SIMULATION=false historique
```

Le chargeur est incrémental et recharge un jour de chevauchement : les compteurs d’historique ne devraient pas augmenter sans apparition de **nouvelles dates**. Faire cette vérification sans supprimer les volumes.

### T5. Fréquence réelle du producteur

```powershell
docker compose logs --since 20m producteur
```

**Observé :** deux événements publiés à environ 5 minutes d’intervalle. Les observations Open-Meteo peuvent rester identiques plusieurs cycles.

### T6. Redis et Streamlit

```powershell
docker compose exec redis redis-cli PING
docker compose exec redis redis-cli GET meteo:latest:paris
docker compose exec redis redis-cli GET meteo:latest:lille
docker compose exec redis redis-cli ZREVRANGE meteo:temperatures 0 -1 WITHSCORES
```

**Attendu :** `PONG`, valeurs JSON des deux stations et classement. Vérifier les onglets <http://localhost:8501> : **Historique (PostgreSQL)** et **Temps réel (Redis)**.

### T7. Message invalide et topic de rejets

```powershell
docker compose exec producteur python -m app.envoyer_invalide
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic mesures_rejets --from-beginning --max-messages 1 --timeout-ms 10000
```

```sql
SELECT source, raison, recu_le
FROM rejet ORDER BY recu_le DESC LIMIT 10;
```

**Observé :** rejet de température `9999` dans PostgreSQL et un message Kafka `mesures_rejets`. Attention : relancer le script volontairement invalide crée **un nouveau test de rejet** avec un horodatage différent.

### T8. Redémarrage sans perte

```powershell
docker compose down
docker compose up --build -d
docker compose ps -a
```

**Observé :** les services ont redémarré. Vérifier aussi les 744 observations historiques par station dans PostgreSQL après reprise.

### T9. Clone neuf (à faire avant tag)

Sur une **autre machine** ou dans un dossier de test, après avoir arrêté l’ancienne stack pour libérer les ports :

```powershell
git clone https://github.com/iclidark/projet-final-kafka-meteo.git essai-v3
cd essai-v3
Copy-Item .env.example .env
# Modifier le mot de passe placeholder et garder SIMULATION=true
docker compose up --build -d
docker compose ps -a
```

**Attendu :** démarrage de tous les composants depuis les fichiers versionnés. Attention : les images Docker doivent déjà être accessibles, ou le téléchargement nécessitera Internet. Après vérification : `docker compose down` **sans `-v`**. La stack de test occupe les mêmes ports que la stack principale : ne pas les lancer simultanément.

## 3. Sécurité et préparation du dépôt

```powershell
git ls-files .env
git check-ignore -v .env
git log --all -- .env
git status
```

**Attendu :** `git ls-files .env` et `git log --all -- .env` ne renvoient **aucun nom/fichier** ; `git check-ignore` identifie une règle `.gitignore`; `git status` est propre après le commit. Vérifier également l’absence de secrets littéraux dans les autres fichiers suivis.

Le mot de passe PostgreSQL étant apparu dans des captures de travail, **changer le mot de passe du rôle dans PostgreSQL et celui de `.env` de manière coordonnée** ; ne pas effacer le volume de données pour le faire.

## 4. Pièces justificatives recommandées

Enregistrer les captures dans `preuves/` **sans identifiants ni secrets**, par exemple `01_pgadmin_historique.png`, `02_sans_doublon.png`, `03_logs_kafka_5min.png`, `04_rejet_postgres.png`, `05_rejet_kafka.png`, `06_streamlit_historique.png`, `07_streamlit_redis.png`, `08_tests_pytest.png`, `09_clone_neuf.png`. Ce dossier est à créer et les images ne sont **pas automatiquement présentes** dans les fichiers fournis.

## 5. Conditions préalables à l’étiquette v1.0

- [ ] Autorisation individuelle confirmée par l’enseignant
- [ ] Dépôt GitHub **privé** et enseignant invité
- [ ] `.env` et tout secret absents des commits, y compris de l’historique
- [ ] Test `pytest` et test de clone neuf effectués ou leurs limites clairement documentées
- [ ] README et architecture à jour, nouveau commit poussé sur `main`
- [ ] Tag `v1.0` créé **après** ces vérifications et poussé sur GitHub

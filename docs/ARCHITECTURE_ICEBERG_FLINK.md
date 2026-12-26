# AeroGuard Morocco — Architecture cible Iceberg + Spark + Flink

**Base:** `aeroguard-platform-main.zip` fourni par l'equipe, 14 decembre 2026.

**Nature:** prototype academique de recherche et d'analyse. Les scores d'atypicite NE sont PAS des probabilites d'accident, des instructions de pilotage ou des avis de securite aeronautique.

## 1. Point de depart et migration

| Dans l'archive d'origine | Action dans cette version |
|---|---|
| `producers/collect_history.py` : ADS-B Exchange Readsb, gzip puis normalisation | Conserve. Nouveau Bronze prefere les reponses originales `.json.gz` si elles existent. |
| `producers/download_weather_history.py` : Open-Meteo, cache de reponses ERA5/GFS | Conserve. Nouveau Bronze prefere `data/weather/cache_v2/`. |
| `producers/enrich_history.py` : enrichissement Python deja effectue | Conserve pour comparaison uniquement. Silver reconstruit la jointure avec Spark. |
| `lakehouse/bronze/` et `lakehouse/spark_session.py` : Delta Lake | Conserves comme LEGACY. Nouveau pipeline sous `lakehouse/medallion.py` et `lakehouse/iceberg_session.py`. |
| `ml/features.py`, `ml/train.py`, `reports/ml_report.md` | Conserves ; nouvel entrainement `ml/train_iceberg.py` sur Gold. |
| `dashboard/app.py` original | Sauvegarde en `dashboard/legacy_m3_app.py`; nouveau dashboard unifie Mongo/Gold/ML. |
| `data/*/*.jsonl` du ZIP sont des pointeurs Git LFS (133 octets) | Dans le VRAI clone Git, `git lfs pull` avant Spark. Le ZIP seul ne contient pas les 5 Go. |

**Important:** les archives Readsb distribuees pour evaluation sont des echantillons du *premier jour de chaque mois*. La plage 2017-2026 ne constitue pas une serie continue de dix annees. Respecter les droits d'acces, de redistribution et d'entrainement ADS-B Exchange, meme si un depot est prive.

## 2. Architecture globale

```mermaid
flowchart TB
  subgraph HIST[Voie historique - batch]
    ADSB[ADS-B Exchange - Readsb gzip] --> BRO[Aviation API raw / Bronze Iceberg]
    ERA[Open-Meteo API cache ERA5/GFS] --> BRW[Weather API raw / Bronze Iceberg]
    BRO --> SIL_A[Spark - normalisation / DQ / de-dup]
    BRW --> SIL_W[Spark - meteo normalisee horaire]
    SIL_A --> JOIN[Spark - LEFT JOIN grid_id + weather_hour]
    SIL_W --> JOIN
    JOIN --> ENR[Iceberg Silver enriched]
    ENR --> GOLD[Iceberg Gold KPI + ML features]
    GOLD --> TRAIN[Modeles A/B IF + Random Forest]
    GOLD --> DASH[Streamlit]
  end
  subgraph LIVE[Voie temps reel + rejeu]
    OP[OpenSky API] --> KP[Python producer]
    OM[Open-Meteo API] --> WP[Python weather producer]
    RP[Python historical replay] --> KP
    KP --> KAF[Kafka aviation.flights.raw]
    WP --> KFW[Kafka weather.hourly.raw]
    KFW --> FLINK[Flink KeyedCoProcess + KeyedProcess ML]
    KAF --> FLINK
    TRAIN -.models joblib + manifest.-> FLINK
    FLINK --> KSC[Kafka aviation.flights.scored]
    KSC --> MS[Python Mongo upsert sink]
    MS --> MGO[(MongoDB positions / alerts / predictions)]
    MGO --> DASH
  end
  AIR[Airflow - ordonnancement batch] -.-> BRO
  AIR -.-> BRW
```

### Contrats d'interfaces

| Interface | Cle | Champs minimaux | Emplacement |
|---|---|---|---|
| Vol Kafka `aviation.flights.raw` | `icao24` | `event_id,event_ts,icao24,latitude,longitude,altitude_m,geo_altitude_m,velocity_mps,vertical_rate_mps,heading_deg,on_ground,mode,source` | `producers/flight_producer.py`, `replay/producer.py` |
| Meteo Kafka `weather.hourly.raw` | `mode:grid_id` | `grid_id,weather_hour,mode,temperature_2m,wind_speed_250hPa,temperature_250hPa,geopotential_height_250hPa` | `producers/weather_*_producer.py` |
| Flink result Kafka `aviation.flights.scored` | value JSON | vol + `weather_upper_match,rule_alert,anomaly_score,anomaly_flag,predicted_altitude_m,predicted_velocity_mps,alert_flag,model_version` | `streaming/flink_job.py` |
| MongoDB | `mode:event_id` | positions historiques, alertes, predictions ; positions courantes `mode:icao24` | `streaming/mongo_sink.py` |
| Iceberg | `ag.bronze.*`, `ag.silver.*`, `ag.gold.*` | Tables batch versionnees (warehouse Hadoop local) | `lakehouse/medallion.py` |

**Scoping** : `mode=live` et `mode=replay` sont des contextes distincts. La cellule `grid_id = floor(lat):floor(lon)` doit gerer correctement les longitudes negatives (`33.57,-7.59 -> 33:-8`). Le temps est en **UTC**, la meteo **horaire**. Le niveau meteo 250 hPa n'est associe a l'altitude de croisiere que sous une tolerance experimentale de 1000 m. La jointure est approximative (1 degre de latitude/longitude). Avant mars 2021, les variables meteo 250 hPa utilisees par le collecteur sont generalement indisponibles.

## 3. Noms des tables Medallion

| Couche | Table | Travail Spark |
|---|---|---|
| Bronze | `ag.bronze.aviation` | 1 enregistrement par avion extrait du brut Readsb ; provenance fichier, charge JSON brute |
| Bronze | `ag.bronze.weather` | Reponses horaires API Open-Meteo du cache, ou fallback JSONL normalise |
| Silver | `ag.silver.aviation` | Nettoyage, conversion pieds/knots/m/s, timestamp, ICAO, doublons |
| Silver | `ag.silver.aviation_rejected` | Enregistrements invalides a investiguer |
| Silver | `ag.silver.weather` | ERA5 + GFS combines par `(grid_id,weather_hour)` |
| Silver | `ag.silver.enriched` | LEFT JOIN et controles de compatibilite 250 hPa |
| Gold | `ag.gold.ml_features` | Segments par appareil (rupture >180s), acceleration, variation de cap, altitude suivante |
| Gold | `ag.gold.traffic_daily` | Comptages par jour echantillonne, avions distincts, couverture meteo |
| Gold | `ag.gold.traffic_hourly` | Positions par cellule et heure, moyennes, cas a examiner |
| Gold | `ag.gold.traffic_by_cell` | Concentrations geographiques |
| Gold | `ag.gold.weather_analytics` | Stratification par vent en altitude (descriptif, non causal) |

La premiere migration est un **full refresh batch** reproductible (overwrite atomique des tables). Le mode incremental `MERGE INTO` avec manifest, gestion des fichiers entrants et catalogue partage devra etre ajoute pour un vrai deploiement multi-noeuds. Le catalogue Iceberg Hadoop local est adapte au laboratoire, pas a des ecritures concurrentes multi-machines.

## 4. Installation Windows PowerShell (depuis le VRAI clone)

Ce ZIP est un paquet de code. **Copiez les nouveaux fichiers dans votre clone Git `D:\aeroguard-platform`**, ne remplacez pas le dossier `data` par les pointeurs LFS du ZIP. Il faut que le dossier `.git` existant reste intact.

Privelegier **WSL2 Ubuntu** pour Spark sous Windows (Java 17). PyFlink tourne dans Docker Desktop.

```powershell
cd D:\aeroguard-platform
git lfs install
git lfs pull
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements-iceberg-flink.txt
python -m scripts.verify_inputs
```

**Ne melangez pas `requirements-m3.txt` (ancienne pile ML) et `requirements-iceberg-flink.txt` : l'entrainement et Flink doivent partager la meme version de scikit-learn.**

Si Spark ne trouve pas Java, configurez `JAVA_HOME` pour **JDK 17**. Le premier lancement Spark telecharge le runtime Iceberg 1.12 depuis Maven Central. Aucune table ne peut etre creee hors connexion sans les JAR mis en cache.

Pour lire les archives originales plutot que les JSONL precedemment normalises :

```powershell
python -m lakehouse.medallion --step all --aviation-source raw --weather-source raw
```

Si les originaux ne sont pas disponibles dans le clone (par exemple seuls les 3 JSONL ont ete partages par LFS) :

```powershell
python -m lakehouse.medallion --step all --aviation-source normalized --weather-source normalized
```

**Attention** : le fallback normalise est un chemin d'integration fonctionnel mais ne prouve pas une transformation depuis l'API brute. Pour cette preuve academique, conservez quelques vrais `.json.gz` et reponses JSON brutes Open-Meteo.

Par defaut, `--step all` enchaine Bronze -> Silver -> Gold. Pour relancer independamment :

```powershell
python -m lakehouse.medallion --step bronze
python -m lakehouse.medallion --step silver
python -m lakehouse.medallion --step gold
```

Les KPI et les features sont exportes automatiquement sous `data/gold_exports/` au format Parquet pour l'interface sans demarrer Spark. Les tables de reference demeurent Iceberg.

## 5. Entrainement du modele sur Gold

```powershell
python -m ml.train_iceberg
```

Sorties : `ml/models/model_bundle.json`, `isoforest_A.joblib`, `isoforest_B.joblib`, `rf_altitude_A/B.joblib` et `rf_velocity_A/B.joblib` si assez de donnees, `reports/iceberg_ml_metrics.json`.

- Isolations Forest A/B sur les **memes lignes ayant meteo compatible**, separation par **journees distinctes**.
- Regression RandomForest A/B sur le changement d'altitude/vitesse vers la prochaine observation **45-180 secondes** plus tard ; comparaison avec persistance.
- Plus de trois journees historiques independantes sont necessaires pour train/validation/test.
- Pas de modele si le dataset ne satisfait pas la cohorte minimale. Ne pas inventer de resultats.
- Les fichiers `.joblib` sont des binaires executes au chargement : ne charger que des modeles produits par votre equipe et verifiés par SHA-256. Les memes versions de sklearn doivent etre installees en formation et dans Flink.

## 6. Demarrage complet du streaming Kafka + Flink + Mongo

A executer **apres l'entrainement**, dans PowerShell, plusieurs terminaux :

```powershell
# 1) Infra et topics
docker compose up -d --build
python -m scripts.create_topics

# 2) Executer le job Flink (jobmanager web : http://localhost:8081)
docker compose exec flink-jobmanager flink run -py /opt/flink/usrlib/streaming/flink_job.py

# 3) Consumer MongoDB (ne pas fermer)
python -m streaming.mongo_sink

# 4) Alimenter la meteo live (autre terminal)
python -m producers.weather_live_producer

# 5) Alimenter les positions OpenSky live (autre terminal)
python -m producers.flight_producer --interval 120

# 6) Dashboard (autre terminal)
streamlit run dashboard/app.py
```

`MONGO_URI=mongodb://localhost:27018` sur l'ordinateur hote (port externe du Docker Compose original conserve). Le broker expose `localhost:9092` a l'hote, et `kafka:19092` aux conteneurs. Le job Flink lit deux topics et ecrit dans `aviation.flights.scored`; un worker Python distinct lit ce topic et met MongoDB a jour de facon idempotente sur `mode:event_id`.

> **Limitations d'exploitation** : jointure meteo Flink en *temps de traitement* (si la meteo arrive apres un vol, cette observation n'est pas corrigee retroactivement). Pour replay, PUBLIER LA METEO avant les vols, puis laisser le job Flink rattraper le topic. Les alertes Spark/Mongo sont des alertes analytiques. Kafka->Mongo offre une livraison au moins une fois et des upserts idempotents, pas une transaction distribuee exactement-once.

### Replay d'une journee historique

Demarrez Kafka, Mongo, Flink et le sink Mongo d'abord. Dans un autre terminal, publiez la meteo **avant** le replay ; laissez Flink la consommer, puis envoyez les vols.

```powershell
python -m producers.weather_replay_producer --date 2024-06-01
python -m replay.producer --date 2024-06-01 --speed 60 --limit 300
```

Choisir une journee **effectivement presente** dans les deux datasets. Les replays multi-annees sont fragmentes par mois ; ne pas extrapoler un traffic journalier complet. Le mode replay ne doit pas remplacer les positions live.

### Demo HORS ligne sur donnees SYNTHETIQUES (pas des observations reelles)

```powershell
python -m scripts.make_demo_inputs
python -m lakehouse.medallion --step all --aviation-source raw --weather-source raw --aviation-root data/demo_inputs/history --weather-cache data/demo_inputs/weather/cache_v2
python -m ml.train_iceberg
# Redemarrer Flink apres avoir cree les modeles
python -m producers.weather_replay_producer --file data/demo_inputs/weather/replay.jsonl --date 2024-06-01
python -m replay.producer --file data/demo_inputs/history_normalized.jsonl --date 2024-06-01 --speed 60 --limit 300
```

Si vous souhaitez verifier **Flink sans modele**, c'est possible : seules les regles analytiques produisent des alertes et `model_status=not_trained` le signale explicitement.

## 7. Organisation et processus de l'equipe (3 membres)

| Etape / priorite | Membre 1 — Data Engineering | Membre 2 — Big Data | Membre 3 — ML & BI | Validation / dependance |
|---|---|---|---|---|
| Sprint 1 | S'assurer des archives reels, Git LFS, tests OpenSky et meteo | Validation des schemas et Bronze API raw | EDA des mesures, hypothese/contrat ML | M2 depend du contrat M1 |
| Sprint 2 | Kafka topics et producteurs live/replay | Spark Silver, meteo, quality + Gold Iceberg | Features Gold, jeux d'entrainement | Donnees enrichies Spark -> M3 |
| Sprint 3 | Rejeu et cadence OpenSky; premiers DAG | Flink Kafka join + logique state + Mongo sink | Train A/B, RF, bundle/model card | M2 attend manifest ML de M3 |
| Sprint 4 | Fiabilite, Airflow, procedures de lancement | Tests bout-en-bout, performance, checkpoints | Streamlit et validation ML | Demo filmable, rapport scientifique |

**Critere 'Done'** : code commite + commandes de reproduction + sortie verifiee + test d'echec documente + revue croisee.

## 8. Recette integrale (equipe)

1. `python -m scripts.verify_inputs` ; pas de LFS pointers dans les sources utilisables.
2. Premier `python -m scripts.make_demo_inputs` ; ensuite `pytest -q tests/test_iceberg_new_pipeline.py`.
3. Verification batch Spark (environnement avec JVM+Iceberg JAR) : `RUN_ICEBERG_IT=1 pytest -q tests/test_iceberg_spark_integration.py` sous Linux/WSL2 ; sur Windows definir la variable avec `$env:RUN_ICEBERG_IT="1"`.
4. Verifier `ag.bronze.aviation`, `ag.silver.enriched` (meme nombre de positions valides), Gold `traffic_daily` et `ml_features`.
5. Produire `model_bundle.json` et le rapport `iceberg_ml_metrics.json` ; verifier les periodes train/val/test.
6. Lancer conteneurs + topics + Flink + Mongo sink. Precharger la meteo replay, rejouer les vols.
7. Verifier des documents dans `positions_current`, `positions_history`, `alerts`, `predictions`.
8. Ouvrir Streamlit : mode `replay`, carte, KPI, comparaison ML. Un avion rejoue ne doit pas ecraser un avion live.
9. Rejouer deux fois les memes `event_id` : pas de doublon d'alerte Mongo grace aux `_id` stables.
10. Preparer une demonstration de 5 minutes et rediger les limites (taille, resolution, absence de labels d'incident, biais historiques, droit des donnees).

## 9. Risques et limites connus

- **Licence** : ADS-B Exchange sample-data n'est pas automatiquement utilisable pour entrainement/distribution ; demander l'autorisation necessaire. Open-Meteo implique attribution et limites d'API.
- **Couverture** : `(32,36,-9,-5)` est un corridor pilote, **pas tout le Maroc**.
- **API brute** : le ZIP n'inclut pas les archives lourdes ni le cache (Git LFS seulement pour certains JSONL). Bronze passe en fallback si necessaire ; l'exercice peut etre refait sur un petit echantillon brut conserve.
- **Meteo altitude** : niveau unique 250 hPa + tolerance 1000m + maille 1 degre, pas d'interpolation spatiale/temporelle/verticale.
- **Flink** : state par cellule/heure en temps de traitement, pas de correction automatique de l'arrivee tardive, pas de modeles decompiles en SQL.
- **Modeles** : IsolationForest non supervise ; pas de mesure de precision de detection d'accident sans labels authentiques. RF predit une variation statistique a horizon court, sans role operationnel.
- **Production** : authentification Kafka/Mongo, TLS, rate limits, catalog Iceberg REST multi-noeuds, compactage Iceberg, monitoring, gestion d'erreur et CI/CD restent a industrialiser.

## 10. References officielles

- Apache Iceberg Spark catalog et ecriture : https://iceberg.apache.org/docs/latest/spark-getting-started/
- Compatibilite Iceberg / Spark : https://iceberg.apache.org/multi-engine-support/
- Flink Kafka DataStream : https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/
- Flink Python dans Docker : https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/resource-providers/standalone/docker/
- OpenSky API : https://openskynetwork.github.io/opensky-api/rest.html
- Open-Meteo Historical Weather : https://open-meteo.com/en/docs/historical-weather-api
- ADS-B Exchange Sample Data : https://www.adsbexchange.com/data-products/sample-data/

# AeroGuard Morocco — Mode d'emploi COMPLET du projet

**Version :** 2026-12-14 — architecture Spark 3.5 + Iceberg 1.12, Kafka, Flink 1.20, MongoDB, Airflow 3.4, Streamlit.

**Public :** équipe de 3 élèves ingénieurs. **Objectif :** prototype reproductible d'analyse du trafic aérien et d'anomalies statistiques (PAS un outil de sécurité aérienne certifié).

## 1. Ce qui existait et ce qui a été ajouté

Base examinée : dépôt `aeroguard-platform-main.zip` + précédent correctif Iceberg/Flink. L'historique ADS-B Exchange et Open-Meteo avait été collecté et enrichi en Python, le code précédent possédait un premier Lakehouse Iceberg et un job Flink. Cette livraison **préserve** le code existant et ajoute :

1. DAG Airflow batch complet (12 étapes, avec dépendances et critères d'arrêt).
2. DAG Airflow pour l'état de Kafka/Flink/MongoDB.
3. DAG manuel de rejeu météo puis vols, limité dans le temps.
4. Exécuteur uniforme `scripts.pipeline` (même commandes en terminal et dans Airflow).
5. Acquisition depuis les API **optionnelle et soumise à autorisation**, jamais lancée automatiquement sans configuration explicite.
6. Quality gates Bronze / Silver / Gold (contrôle des volumes, doublons, intégrité des jointures).
7. Entraînement, évaluation HOLDOUT indépendante et contrôle d'intégrité SHA-256 des modèles.
8. Manifeste de l'exécution, traçabilité et nouvelle page du dashboard.
9. Image Airflow+Spark pour Docker ; service Python permanent `mongo-sink` sous Docker Compose.
10. Tests sur données synthétiques et guide de déploiement Windows/WSL2.

**IMPORTANT :** les fichiers volumineux contenus dans votre ZIP d'archive sont des pointeurs Git LFS et non les 5 Go réels. Le **clone Git local** reste la source de données réelle : `git lfs pull`.

## 2. Architecture fonctionnelle

```mermaid
flowchart TB
    S1[ADS-B Exchange: archives API samples] --> B1[Bronze: Iceberg aviation raw]
    S2[Open-Meteo: historique ERA5 / GFS cache] --> B2[Bronze: Iceberg weather raw]
    B1 --> SR1[Spark: normaliser et dedupliquer vols]
    B2 --> SR2[Spark: meteo par grille et heure UTC]
    SR1 --> JOIN[Spark: jointure spatio-temporelle et controle vertical]
    SR2 --> JOIN
    JOIN --> SIL[Silver: Iceberg enriched]
    SIL --> GOLD[Gold: ml_features + KPI traffic_daily/hourly/cell/weather]
    GOLD --> TRAIN[ML: IsolationForest A/B et RF A/B]
    TRAIN --> EVAL[Evaluation sur jours de test + rapport]
    GOLD --> DASH[Streamlit]

    OP[OpenSky live] --> KP[Python producteur]
    RP[Replay historique borne] --> KP
    WP[Open-Meteo live ou replay] --> KM[Python meteo producteur]
    KP --> KAF[Kafka aviation.flights.raw]
    KM --> KFW[Kafka weather.hourly.raw]
    KAF --> FL[Flink: etat + jointure + features + scoring]
    KFW --> FL
    TRAIN -.fichiers joblib versionnes.-> FL
    FL --> KSC[Kafka aviation.flights.scored]
    KSC --> MS[Mongo Sink idempotent]
    MS --> MONGO[(Mongo: positions, predictions, alerts)]
    MONGO --> DASH
    AF[Airflow DAG batch] -.planifie et controle.-> B1
    AF -.planifie et controle.-> TRAIN
    AM[Airflow DAG streaming monitor] -.verifie.-> KAF
    AM -.verifie.-> FL
    AM -.verifie.-> MONGO
```

### Sources et conventions

- Zone de preuve : **lat 32..36, lon -9..-5**. Elle ne couvre pas l'ensemble du Maroc.
- Grille météo : 1°x1°, clé `grid_id = floor(latitude):floor(longitude)` ; heure UTC `YYYY-MM-DDTHH`.
- Modèle atmosphérique 250 hPa uniquement pour un avion proche de ce niveau (tolérance **1000 m**), pas une mesure locale exacte.
- Les jours ADS-B Exchange gratuits sont des **échantillons mensuels**, pas un historique continu.
- `mode=live` et `mode=replay` n'ont jamais les mêmes positions courantes.
- `event_id` est l'identifiant de déduplication, dans Mongo la clé est `mode:event_id`.

## 3. Les tables Apache Iceberg

| Niveau | Table | Objectif | Critère de qualité |
|---|---|---|---|
| Bronze | `ag.bronze.aviation` | réponse Readsb brute + provenance et JSON | >0 enregistrements, identifiants uniques |
| Bronze | `ag.bronze.weather` | réponse API Open-Meteo brute + provenance | >0, identifiants uniques |
| Silver | `ag.silver.aviation` | validation, unités SI, déduplication | ICAO, coordonnées, événements valides |
| Silver | `ag.silver.aviation_rejected` | conservation des invalides | analyse des rejets |
| Silver | `ag.silver.weather` | fusion des observations ERA5/GFS | unicité de `(grid_id, weather_hour)` |
| Silver | `ag.silver.enriched` | `LEFT JOIN` avion/météo | **même nombre de positions qu'en aviation valide** |
| Gold | `ag.gold.ml_features` | fenêtres avion, cinématique, prochain pas | autant de lignes que Silver enriched |
| Gold | `ag.gold.traffic_daily` | positions, avions distincts, taux météo | somme de positions = Silver |
| Gold | `ag.gold.traffic_hourly` | répartition horaire par cellule | indicateurs calculables |
| Gold | `ag.gold.traffic_by_cell` | densité géographique | agrégats par maille |
| Gold | `ag.gold.weather_analytics` | contexte météo statistique | valeurs manquantes explicitées |

**Remarque :** batch Iceberg = reconstruction intégrale des tables à chaque exécution (full refresh). Le catalogue Hadoop local convient à une démonstration mono-machine ; pour une exploitation multi-nœuds et des écritures concurrentes, migrer vers un catalogue REST et une ingestion incrémentale avec MERGE.

## 4. Airflow : exactement ce qui est orchestré

Airflow ne garde pas les programmes infinis (Kafka producteurs live, Flink, Mongo sink) comme des tâches Bash perpétuelles : ces services sont **supervisés par Docker Compose**. Airflow orchestre le traitement batch de bout en bout, surveille les composants continus et peut lancer un **rejeu limité**.

### DAG `aeroguard_iceberg_medallion` — 12 étapes

```text
01_collecte_api_optionnelle
  -> 02_validation_sources_et_lfs
  -> 03_iceberg_bronze
  -> 04_qualite_bronze
  -> 05_spark_silver_normalisation_meteo
  -> 06_qualite_silver
  -> 07_iceberg_gold_kpi_features
  -> 08_qualite_gold
  -> 09_entrainement_ml_et_evaluation
  -> 10_evaluation_independante_holdout
  -> 11_validation_bundle_ml
  -> 12_publication_manifest_et_rapports
```

Une tâche échouée bloque les tâches suivantes : pas de modèle prétendument valide si Gold est incohérent. La collecte depuis les API n'est active que si les permissions, dates et indicateurs d'activation sont explicitement renseignés.

**Sorties de ce DAG :**

- `data/iceberg_warehouse/` — catalogue local Iceberg
- `data/gold_exports/` — exports Parquet des tables Gold pour ML/Streamlit
- `ml/models/*.joblib` — modèles
- `ml/models/model_bundle.json` — versions, fonctionnalités attendues, seuils, signatures SHA256
- `reports/iceberg_quality.json` — couverture météo et volumes
- `reports/iceberg_ml_metrics.json` — scores de l'entraînement et test
- `reports/ml_holdout_evaluation.json` — évaluation indépendante
- `reports/gate_*.json` — tests de passage Bronze, Silver, Gold, ML
- `reports/pipeline_manifest.json` — preuve cohérente des étapes réussies

**Dans le mode synthétique**, tout est placé dans des chemins séparés contenant `demo_`, sans altérer vos données réelles.

### DAG `aeroguard_streaming_monitor`

Il exécute `scripts.stream_health` (par défaut chaque heure) et vérifie les topics Kafka, un job Flink en état `RUNNING`, MongoDB et les nombres de documents. Si un service est absent, le DAG **échoue** : il ne prétend pas que le pipeline fonctionne.

### DAG `aeroguard_replay_demo`

Il s'exécute **sur déclenchement manuel**, avec le paramètre Airflow `replay_date`. Il contrôle les services, publie la météo historique correspondant au jour, laisse Flink la consommer, puis publie les vols à un débit limité. La jointure Flink actuelle dépend de l'ordre de réception : une arrivée météo après les vols peut produire des données sans météo ; il n'y a pas de correction rétroactive. Les statistiques de couverture le signalent.

## 5. Machine Learning : méthodes détaillées

### 5.1 Problématique et features

**Question de recherche :** la météo améliore-t-elle l'analyse statistique d'atypicité et la prédiction à court terme de l'altitude/vitesse, par rapport aux seules caractéristiques aériennes ?

Modèle A — sans météo :

- `altitude_m`, `velocity_mps`, `abs_vertical_rate_mps`;
- `abs_climb_rate_obs_mps` (dérivée de l'altitude), `abs_accel_mps2`, `abs_turn_rate_dps`;
- pour la régression, conserver les signes, et ajouter le paramètre `horizon_s`.

Modèle B — même cinématique + météo :

- `temperature_2m`, `wind_speed_10m`, `pressure_msl`, `cloud_cover`, `precipitation`;
- `temperature_250hPa`, `wind_speed_250hPa`, `relative_humidity_250hPa`.

Le modèle B est utilisé **seulement** si la météo en altitude est compatible et si toutes les variables nécessaires sont présentes. Sinon le streaming utilise le modèle A, quand ses caractéristiques sont complètes. En cas d'absence de modèles, seules les règles de qualité/atypicité fonctionnent, et la sortie indique `model_status=not_trained`.

### 5.2 Construction des segments

Pour un même `icao24`, un nouvel intervalle de trajectoire commence si la dernière position date de plus de 180 s (ou si l'ordre n'est pas strictement croissant). On ne relie pas deux échantillons distants d'un mois. Les changements de cap sont corrigés modulo 360°. Les dérivées utilisent `delta_t` en secondes, sans extrapolation sur des trous historiques.

### 5.3 Séparation chronologique

- 60 % des jours échantillonnés pour **train**,
- 20 % pour **validation** (calibrage du seuil d'Isolation Forest),
- 20 % pour **test** (évaluation finale).

Les deux variantes A/B utilisent les **mêmes observations complètes** pour isoler l'effet de la météo. L'absence de météo sur une journée la retire de cette comparaison. C'est un biais de sélection à signaler.

### 5.4 Détection d'observations atypiques

`IsolationForest(n_estimators=150, contamination="auto", random_state=42)`. Le score d'anomalie est l'opposé de `score_samples`. Le seuil est le **99e percentile des scores de validation** ; on mesure sur le test le taux d'observations signalées et les quantiles des scores. **Sans étiquettes d'incidents réels, pas de précision, rappel ou F1 d'accidents.** Les alertes ne sont pas des risques ou des instructions aéronautiques.

### 5.5 Prédiction d'altitude / vitesse

Deux objectifs séparés :

- `altitude_next_delta_m` = altitude suivante observée - altitude actuelle ;
- `speed_next_delta_mps` = vitesse suivante - vitesse actuelle.

Les positions suivantes appartiennent au **même segment** et leur écart réel est dans 45..180 s. `RandomForestRegressor(n_estimators=90, min_samples_leaf=3, random_state=42)` entraîne chaque cible avec les features A et B ; le temps à horizon court est fourni comme variable. Le flux utilise **60 s par défaut**, cohérent avec le pas typique de l'historique. Si le corpus d'entraînement n'a pas de données proches de cet horizon, la prédiction 60 s n'est pas validée.

Mesures : `MAE`, `RMSE`, `R²` en holdout, avec une baseline *persistance* (prévoir delta = 0). Un gain négatif indique que le modèle est moins bon que cette baseline. Ne publier une amélioration que si elle est mesurée, jamais supposée.

### 5.6 Modèles et déploiement dans Flink

Après entraînement, les modèles Joblib sont enregistrés dans `ml/models/` et répertoriés dans `model_bundle.json`. Chaque objet possède une signature SHA256 vérifiée au chargement. **N'accepter que des modèles entraînés par l'équipe : Joblib exécute du code à la désérialisation.** Le job Flink charge les modèles à son démarrage ; **redémarrez / resoumettez Flink** après un nouvel entraînement. La date/version du modèle est copiée dans chaque sortie de prédiction.

Le `scoring_core.py` effectue : calcul des variables en ligne -> règles (seuils explicites) -> sélection B si météo compatible, sinon A -> scoring -> prédiction éventuelle -> `Kafka scored` -> MongoDB.

## 6. Installation et mise en route sous Windows (PowerShell)

### Pré-requis

- Windows 10/11, **Docker Desktop + WSL2**, au moins ~12 Go de RAM disponibles pour un test complet (davantage pour l'historique de 5 Go).
- Python **3.11** pour le client/Streamlit ; le conteneur Airflow et les conteneurs Flink utilisent Linux.
- Git et Git LFS. Espace disque pour l'historique, le warehouse Iceberg et les images Docker.
- Accès à Maven Central pour charger le JAR `iceberg-spark-runtime-3.5_2.12:1.12.0` au premier traitement Spark.
- Pas de clés secrètes dans le dépôt : `.env` exclu de Git.

### Étape A. Appliquer le patch et reprendre vos données

```powershell
cd D:\aeroguard-platform
git status
git branch sauvegarde-avant-airflow
Expand-Archive -Path "$env:USERPROFILE\Downloads\AeroGuard_Patch_Complet_Airflow_ML.zip" -DestinationPath "D:\aeroguard-platform" -Force
Copy-Item .env.example .env
git lfs pull
```

Votre clone et ses données restent en place. Si vous avez modifié certains fichiers, sauvegardez-les par commit avant d'extraire le patch.

### Étape B. Test logiciel sans appeler les API : démonstration SYNTHÉTIQUE

Dans `.env`, mettre :

```dotenv
AEROGUARD_DEMO=1
AEROGUARD_MODEL_SUBDIR=demo_models
AEROGUARD_AUTO_COLLECT=0
AEROGUARD_BATCH_SCHEDULE=
```

Puis :

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements-iceberg-flink.txt
python -m scripts.make_demo_inputs
$env:AEROGUARD_DEMO="1"
python -m scripts.pipeline preflight
```

Vous aurez des snapshots Readsb et réponses Open-Meteo **fabriqués pour les tests** dans `data/demo_inputs/`. Les trajectoires synthétiques ne constituent pas des preuves de vols réels.

### Étape C. Démarrer Airflow et exécuter toute la chaîne batch

```powershell
docker compose --profile airflow up -d --build airflow
docker compose --profile airflow logs -f airflow
```

Ouvrir **http://localhost:8080**, utilisateur `admin` ; le mot de passe initial est affiché dans les logs Airflow ou peut être lu avec :

```powershell
docker compose --profile airflow exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

Déclenchez manuellement le DAG **`aeroguard_iceberg_medallion`**, suivez les 12 tâches et examinez les logs de la première erreur éventuelle. Le premier lancement télécharge le JAR Iceberg.

Sorties de la démonstration : `data/demo_iceberg_warehouse`, `data/demo_gold_exports`, `ml/demo_models`, `reports/demo_*`.

> Alternative sans Airflow, sur un Linux/WSL2 avec Java17 et PySpark : `AEROGUARD_DEMO=1 python -m scripts.pipeline run-all`.

### Étape D. Démarrer Kafka, MongoDB et Flink

```powershell
docker compose up -d --build kafka mongodb flink-jobmanager flink-taskmanager
# Une fois Kafka pret :
docker compose --profile streaming run --rm --no-deps mongo-sink python -m scripts.create_topics
docker compose --profile streaming up -d --build mongo-sink
# Verifier qu'aucun autre job n'est deja en RUNNING (http://localhost:8081).
docker compose exec flink-jobmanager flink run -d -py /opt/flink/usrlib/streaming/flink_job.py
```

En mode demo, avec `AEROGUARD_MODEL_SUBDIR=demo_models` dans `.env` **avant** de démarrer Flink. Sinon le job cherche les modèles réels sous `ml/models/` ; faute de modèle, seuls les signalements par règles sont actifs.

### Étape E. Rejeu historique borné

Dans l'interface Airflow, lancer le DAG **`aeroguard_replay_demo`** (date `2024-06-01` pour la démonstration). Il diffuse la météo puis, après un court délai, les avions dans Kafka. La présence de `flink-jobmanager` RUNNING et du sink MongoDB est requise.

Alternative PowerShell :

```powershell
$env:AEROGUARD_REPLAY_DATE="2024-06-01"
python -m scripts.pipeline replay-weather
Start-Sleep -Seconds 20
python -m scripts.pipeline replay-flights
```

### Étape F. Afficher le dashboard

```powershell
$env:AEROGUARD_DEMO="1"
streamlit run dashboard/app.py
```

Ouvrir **http://localhost:8501**. Modules : carte live/replay, Gold KPI, évaluation des modèles, orchestration/qualité.

### Étape G. Basculer sur les données réelles

Remettre `.env` à `AEROGUARD_DEMO=0` et `AEROGUARD_MODEL_SUBDIR=models`, puis **recréer** le conteneur Airflow (pour prendre en compte les variables d'environnement) :

```powershell
# dans le clone Git d'origine :
git lfs pull
docker compose --profile airflow up -d --force-recreate airflow
```

Le DAG sélectionne **les archives de réponses API brutes si elles existent**, sinon les JSONL normalisés que vous avez déjà publiés. Le fichier `history_enriched.jsonl` du script Python **n'est pas utilisé pour Silver** : Spark reconstruit la jointure météorologique.

### Étape H. Collecter explicitement depuis les API (uniquement si autorisé)

Après vérification de la licence des sources, des quotas et des périodes disponibles, renseigner dans `.env` :

```dotenv
AEROGUARD_AUTO_COLLECT=1
AEROGUARD_PROVIDER_AUTHORIZED=1
AEROGUARD_AUTO_WEATHER=1
AEROGUARD_HISTORY_START=2024-06
AEROGUARD_HISTORY_END=2024-06
AEROGUARD_HISTORY_HOUR=12
AEROGUARD_HISTORY_COUNT=5
AEROGUARD_HISTORY_STEP=60
```

Redémarrer Airflow (recréation de l'environnement), puis lancer le DAG batch. Les archives sont téléchargées par `producers.collect_history`, la météo historique par `producers.download_weather_history` ; Bronze les ingère, Silver fait les conversions et la jointure, Gold crée les features/KPI.

**La collecte étendue automatisée n'est PAS activée par défaut.** ADS-B Exchange distribue des échantillons sous des conditions d'accès ; aucun droit de redistribution ou d'entraînement ne doit être supposé.

## 7. Démonstration finale en équipe (scénario vérifiable)

1. Afficher un DAG batch `success` avec 12 tâches et le rapport `pipeline_manifest.json`.
2. Ouvrir le catalogue local Iceberg et compter les enregistrements Bronze, Silver et Gold ; vérifier la conservation des lignes après `LEFT JOIN`.
3. Montrer Gold `traffic_daily` et `ml_features`.
4. Montrer la comparaison A/B et RMSE/MAE/R² versus baseline dans `ml_holdout_evaluation.json`.
5. Ouvrir Flink UI et constater un job `RUNNING` avec du débit ; MongoDB possède `positions_current`, `alerts`, `predictions`.
6. Rejouer **la météo avant les vols**, observer des points sur la carte Streamlit en mode `replay`, puis consulter les alertes analytiques.
7. Répéter les mêmes événements `event_id` : Mongo doit préserver un seul `_id` par mode/événement. Pour les documents `positions_current`, l'heure affichée ne doit jamais reculer.
8. Simuler la panne du sink Mongo, puis le relancer ; vérifier le rattrapage Kafka et les écritures idempotentes.
9. Afficher l'état du DAG de supervision Airflow et expliquer les seuils expérimentaux.
10. Expliquer les limites : échantillons mensuels, absence d'étiquettes d'accidents, météo 1°/heure et 250hPa, catalogue local.

## 8. Répartition et dépendances des membres

| Responsable | Chantiers | Livrables à intégrer | Dépendance |
|---|---|---|---|
| M1 — Sources & orchestration | API Readsb/OpenSky/Open-Meteo, replayer, Kafka, Airflow 3 DAGs, règles d'autorisation, CI | scripts `producers/*`, `replay/*`, DAGs, logs et manifest | M2 doit valider contrats des messages ; M3 indique variables modèle |
| M2 — Lakehouse & streaming | Spark Bronze/Silver/Gold Iceberg, qualité, Flink keyed state, Kafka scored et Mongo sink | tables `ag.*`, quality gates, Flink job, collections Mongo | M1 fournit données brutes ; M3 fournit bundle versionné |
| M3 — Data Science & BI | EDA, segmentation, Isolation Forest A/B, Random Forest A/B, validation holdout, Streamlit | `ml/models`, `reports`, `dashboard/app.py`, modèle prêt à scorer | M2 publie Gold features, M1/M2 exposent topic scored |

### Critère de fin obligatoire de chaque issue GitHub

- Code versionné dans une branche revue par une autre personne.
- Test automatique ou preuve de commande reproductible.
- Interface respectée (schema, nom de table/topic/collection).
- Exemple de résultat lisible et rapport d'erreur éventuel.
- Confirmation qu'aucune donnée d'API non autorisée ni secret n'a été commité.

## 9. Checklist des problèmes fréquents

| Symptôme | Correction |
|---|---|
| Un JSONL contient `version https://git-lfs...` | `git lfs pull` dans le **clone** Git, pas le ZIP. |
| `ModuleNotFoundError: pyspark` | Installer `requirements-iceberg-flink.txt` Python 3.11 ; conteneur Airflow contient les dépendances. |
| `ClassNotFoundException: iceberg` | Contrôler l'accès à Maven Central et `spark.jars.packages` Spark 3.5 / Iceberg 1.12. |
| Airflow DAG non visible | Vérifier `docker compose --profile airflow logs airflow`, répertoire `airflow/dags` et droits de lecture. |
| `gate-silver` échoue | Inspecter doublons `grid_id,weather_hour`, lignes rejetées et ordre des traitements. |
| `train` échoue pour données insuffisantes | Vérifier ≥3 dates valides avec météo en altitude et horizon 45–180 s ; ne pas forcer un faux modèle. |
| `model_status=not_trained` sur la carte | Vérifier le bundle réel/demo et redéployer Flink après entraînement. |
| `Weather upper coverage=0%` | Niveau 250hPa absent, ancienneté GFS, altitude avion incompatible ; utiliser A et signaler la limite. |
| La carte est vide | Contrôler Kafka topics, job Flink RUNNING, Mongo sink et le bon `mode`. |
| Les positions du replay écrasent le live | Contrôler clés `mode:event_id`, `mode:icao24`. |
| API OpenSky 401/429 | Vérifier les identifiants, les quotas et la documentation ; ne pas multiplier les requêtes. |
| OOM lors de Spark | Réduire l'intervalle/test, augmenter RAM, utiliser les données synthétiques ; catalogue Hadoop local non destiné à un gros cluster. |

## 10. Validation obtenue dans l'environnement de création

Les fichiers Python ont été compilés, et les nouveaux tests purs sont exécutables sans Spark/Flink/Docker. Les **15 tests automatisés** sont passés dans l’environnement de création ; le test modèle synthétique entraîne réellement les estimateurs scikit-learn sur un tableau simulé et vérifie le bundle et le rapport holdout. La version cible commune est **scikit-learn 1.6.1** dans Airflow et Flink, pour préserver la compatibilité des objets sérialisés.

**Non validé ici :** Spark+Iceberg avec Java17/JAR réels, connexion aux fournisseurs, construction Docker, soumission du job Flink, DAG Airflow en service. Ces étapes nécessitent l'environnement Docker/WSL de votre équipe et des autorisations d'API.

## 11. Documentation technique officielle

- Iceberg et catalogue Spark : https://iceberg.apache.org/multi-engine-support/
- Spark/Iceberg Quickstart : https://apache.googlesource.com/iceberg/+/master/site/docs/spark-quickstart.md
- Airflow 3.4.1 Quickstart : https://airflow.apache.org/docs/apache-airflow/stable/start.html
- Airflow BashOperator : https://airflow.apache.org/docs/apache-airflow-providers-standard/stable/operators/bash.html
- Flink Kafka Connector 1.20 : https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/datastream/kafka/
- Flink State TTL : https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/state/
- ADS-B Exchange Sample Data : https://www.adsbexchange.com/data-products/sample-data/
- Open-Meteo Historical Weather : https://open-meteo.com/en/docs/historical-weather-api

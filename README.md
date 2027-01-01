# AeroGuard Morocco — projet Big Data & Machine Learning, architecture complète

**Streaming EC2** · FlyItalyADSB par défaut. Définir `FLYITALYADSB_API_KEY` dans le fichier local `.env`. Avec `FLIGHT_INTERVAL_S=10`, les trois rayons de 500 km sont interrogés à tour de rôle en environ 30 s. Données [FlyItalyADSB](https://flyitalyadsb.com/), CC BY-SA 4.0.

**Professional Edition** · [Démarrer les deux interfaces](docs/DEMARRAGE_APPLICATION.md) · [Parcours des sept pages](docs/INTERFACE_PROFESSIONNELLE.md) · [Validation et mesures](reports/VALIDATION_PROFESSIONAL_EDITION.md)

**Streaming sur macOS** · [Démarrage et contrôles](docs/DEMARRAGE_APPLICATION.md#tester-le-streaming-réel-sous-macos) · [Reprise Flink](reports/VALIDATION_STREAMING_MACOS.md) · [Test de charge sur historique](reports/CHARGE_REPLAY_MACOS.md)

**Démonstration ENSIAS.** Consulter le [démarrage Windows](docs/DEMARRAGE_LIVE.md), les [contrats de données](docs/ARCHITECTURE_FINALE.md) et le [bilan des tests](reports/VALIDATION_E2E.md). Le verdict live figure dans `reports/live_e2e.json`. Le résultat ML est indépendant.

**ENSIAS · 3 membres · Apache Iceberg + Spark + Kafka + Flink + MongoDB + Streamlit + Airflow**

Le code de ce dépôt prolonge les collecteurs existants de l'équipe, son enrichissement Python historique et le premier patch Iceberg/Flink. Il fournit maintenant **la chaîne batch orchestrée intégralement par Airflow**, une voie streaming supervisée séparément, une évaluation ML indépendante et les contrôles de qualité Bronze/Silver/Gold.

[Préparer et présenter la démonstration locale en cinq minutes](docs/DEMONSTRATION_LOCALE.md)

**[Guide français détaillé : installation, architecture, DAG Airflow, apprentissage ML, streaming, tests et rôles](docs/PROCESSUS_COMPLET_AIRFLOW_ML.md)**

## Architecture

```text
                            BATCH : Airflow DAG (12 étapes)
API ADS-B Readsb -----+-> Spark + Iceberg Bronze -> Silver (enrichissement Spark)
API Open-Meteo -------+                                |
                                          Gold (KPI, features ML)
                                                    |
                                   Train Isolation Forest A/B + RF A/B
                                                    |
                                    Test holdout -> Bundle SHA256
                                                    |
LIVE FlyItalyADSB -----> Kafka flights ----+            |
Open-Meteo live ---> Kafka weather ----+----> Flink (état + scoring)
Replay historique -> Kafka flights ----+           |
                                              Kafka scored
                                                   |
                                                MongoDB
                                                   |
                               Streamlit : carte, alertes, prédictions, KPI
```

**Le fichier `data/processed/history_enriched.jsonl` reste une référence : le Silver Iceberg recalcule la jointure météo directement avec Spark.**

## Démarrage 1 : sans vraies API ni 5 Go de données (démonstration)

PowerShell à la racine de votre clone :

```powershell
Copy-Item .env.example .env
# Dans .env : AEROGUARD_DEMO=1 et AEROGUARD_MODEL_SUBDIR=demo_models
python -m scripts.make_demo_inputs
$env:AEROGUARD_DEMO="1"
python -m scripts.pipeline preflight
docker compose --profile airflow up -d --build airflow
```

Airflow : http://localhost:8080. Lancer le DAG **`aeroguard_iceberg_medallion`**. Les sorties seront dans `data/demo_iceberg_warehouse`, `data/demo_gold_exports`, `ml/demo_models`, `reports/demo_*`. Airflow 3 standalone est limité au développement.

## Démarrage 2 : infrastructure streaming

```powershell
docker compose up -d --build kafka mongodb flink-jobmanager flink-taskmanager
docker compose --profile streaming run --rm --no-deps mongo-sink python -m scripts.create_topics
docker compose --profile streaming up -d --build mongo-sink
# Après l'entraînement ML, dans une seule session :
docker compose exec flink-jobmanager flink run -d -py /opt/flink/usrlib/streaming/flink_job.py
```

Flink UI : http://localhost:8081. Pour le rejeu, déclencher le DAG manuel **`aeroguard_replay_demo`** dans Airflow, date `2024-06-01`. Il ne faut pas lancer deux jobs Flink identiques.

### Valider le rejeu historique en local

Avec les modèles entraînés, le job Flink actif et le profil streaming démarré, exécuter depuis le venv du projet, hors mode démo, pour le 1er juin 2024.

1. Lancer `python -m scripts.stream_health` pour vérifier les topics, MongoDB et la présence d’un seul job AeroGuard actif.
2. Lancer `python -m scripts.pipeline replay-weather`. Dans Flink UI, attendre que la jointure ait reçu les 384 observations météo avant d’envoyer les vols. La jointure attend jusqu’à 20 s par cellule en cas de météo absente.
3. Lancer `python -m scripts.pipeline replay-flights` puis attendre la fin du traitement des 600 positions.
4. Lancer `python -m scripts.check_replay` et ouvrir la carte Streamlit en mode **replay**.

Le contrôle compare les identifiants, avions et horodatages aux données sources, puis vérifie les positions courantes et la présence des alertes et prédictions attendues selon l’historique MongoDB. Les taux de correspondance météo et la qualité des modèles nécessitent une analyse séparée. Les variables `AEROGUARD_REPLAY_DATE` et `AEROGUARD_REPLAY_LIMIT` doivent rester identiques entre envoi et contrôle. Un même rejeu déjà enregistré peut satisfaire ce contrôle sans nouvelle écriture.

Pour le direct après vérification des identifiants et quotas API :

```powershell
docker compose --profile live up -d --build weather-producer flight-producer
```

## Démarrage 3 : dashboard et contrôles

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements-iceberg-flink.txt
$env:AEROGUARD_DEMO="1"
streamlit run dashboard/app.py
```

Dashboard : http://localhost:8501. Les onglets affichent la **carte live/replay**, les **KPI Gold**, les **résultats ML**, et la **preuve d'orchestration/qualité**.

## Utilisation des vrais fichiers existants

1. `git lfs pull` dans votre vrai clone ; ne pas se contenter des fichiers LFS du ZIP.
2. Mettre `AEROGUARD_DEMO=0` et `AEROGUARD_MODEL_SUBDIR=models` dans `.env`, recréer Airflow/Flink.
3. Déclencher le DAG batch. Bronze privilégie les archives Readsb `.json.gz` et la cache Open-Meteo si disponibles ; sinon fallback sur les fichiers normalisés publiés par votre équipe.
4. La collecte API est **désactivée** par défaut : activation explicite et **autorisations** obligatoires.
5. Après un nouvel entraînement, **redémarrer le job Flink** pour charger le nouveau bundle. Un modèle n'est pas automatiquement déployé par Airflow.

### Outils de commande locaux (sous environnement Spark prêt)

```bash
python -m scripts.pipeline preflight
python -m scripts.pipeline bronze
python -m scripts.pipeline gate-bronze
python -m scripts.pipeline silver
python -m scripts.pipeline gate-silver
python -m scripts.pipeline gold
python -m scripts.pipeline gate-gold
python -m scripts.pipeline train
python -m scripts.pipeline evaluate
python -m scripts.pipeline gate-models
python -m scripts.pipeline publish
```

Équivalent : `python -m scripts.pipeline run-all` (inclut `collect`, désactivé par défaut).

## Tests

```bash
python -m pytest -q tests/test_iceberg_new_pipeline.py tests/test_pipeline_orchestration.py
python -m compileall -q lakehouse ml streaming producers replay scripts dashboard airflow/dags
```

**Intégration Spark réelle, optionnelle :** `RUN_ICEBERG_IT=1 pytest -q tests/test_iceberg_spark_integration.py` (nécessite PySpark, Java17 et téléchargement Maven). Les anciens tests Delta restent dans `tests/` et nécessitent l'ancien environnement `delta-spark`, non installé par défaut dans cette nouvelle pile Iceberg.

## Responsables

- **M1 :** API, collecte, replay, Kafka, DAG Airflow, contrôle des droits/licences.
- **M2 :** Spark/Iceberg Medallion, qualité, Flink, MongoDB.
- **M3 :** features/ML, évaluation A/B, KPI, dashboard Streamlit.

**Note scientifique :** ADS-B Exchange fournit des échantillons mensuels, pas 10 années continues ; la zone de pilote n'est pas tout le Maroc. Aucun score ML ne doit être présenté comme la détection prouvée d'un accident. Ne publiez jamais les identifiants API, ni les modèles et datasets sans autorisation.

## GitHub Actions / deployer et VOIR le projet (version 24/12/2026)

**Guide CI/CD pas-a-pas :** [docs/DEPLOIEMENT_GITHUB_ACTIONS.md](docs/DEPLOIEMENT_GITHUB_ACTIONS.md).  
**Rapport de finalisation :** [docs/RAPPORT_AVANCEMENT_DEPLOIEMENT.md](docs/RAPPORT_AVANCEMENT_DEPLOIEMENT.md).

La version expediee depuis le ZIP contient quatre workflows :

- `.github/workflows/ci.yml` : tests Python, YAML, validation Docker Compose, build + smoke test Docker Mongo/Streamlit.
- `.github/workflows/publish-ghcr.yml` : publie `ghcr.io/aeroguard-morocco/aeroguard-platform-dashboard:<SHA>`.
- `.github/workflows/deploy-demo.yml` : deploy manuel via SSH sur un VPS avec Docker.
- `.github/workflows/deploy-full-experimental.yml` : mise a jour manuelle des conteneurs full-stack sur un clone VPS deja configure (sans lancer le DAG ni Flink automatiquement).

**Demonstration rapide, sans vraies donnees ni API (SYNTHETIQUE) :**

```bash
docker compose -f docker-compose.demo.yml up -d --build
# http://localhost:8501 -> menu "Carte en temps reel / rejeu" -> mode "demo"
```

Ce mode verifie MongoDB et Streamlit, pas la chaine Kafka/Flink. La voie
scientifique complete se lance avec les trois DAGs et les services Docker du
[guide Airflow](docs/PROCESSUS_COMPLET_AIRFLOW_ML.md). Aucune vraie donnee
aviation n'est embarquee dans l'image de dashboard, ni dans les actions CI.

### Vérifier les données Gold

Après Silver, lancer `python -m scripts.pipeline gold` puis `python -m scripts.pipeline gate-gold`.
Le calcul lit les positions enrichies et publie les variables ML dans Iceberg.
Les agrégats utilisent cette table publiée. Les exports Parquet proviennent des cinq tables Iceberg.

| Table | Une ligne par |
| --- | --- |
| `ml_features` | événement Silver, y compris les positions sans météo |
| `traffic_daily` | jour UTC et mode |
| `traffic_hourly` | jour, heure UTC, cellule et mode |
| `traffic_by_cell` | cellule et mode sur toute la période |
| `weather_analytics` | jour UTC, classe de vent et mode, y compris `not_available` |

Le contrôle vérifie les identifiants Silver, l’unicité des groupes, les volumes et l’égalité des exports avec les tables, doublons compris.
Consulter `reports/gate_gold.json` avant de publier. En mode démo, consulter `reports/demo_gate_gold.json`.
La couverture météo globale du tableau de bord pondère chaque taux journalier par le nombre de positions observées.

# AeroGuard Morocco — validation locale du 28 décembre 2026

**LIVE PASS et ML live PASS** aux contrôles de 22 h 55 min 06 s et 23 h 06 min 36 s UTC sur la branche feat/finalisation-streaming-live. Ce résultat décrit une observation ponctuelle. Le rapport [live_e2e.json](live_e2e.json) est remplacé à chaque exécution.

## Preuves live

Le dernier contrôle a retrouvé 13 avions récents, 40 observations, 34 prédictions et une alerte dans la fenêtre de 600 secondes. La dernière observation avait 117 secondes. Les 13 avions ont été corrélés, les KPI concordent et le producteur météo a renouvelé ses 16 cellules après 23 h UTC. Les neuf services Compose fonctionnaient.

### [Contrôle détaillé de 22 h 55 UTC](live_e2e_2255.json)

OpenSky et Open-Meteo ont alimenté Kafka depuis les producteurs réels. Le premier essai avant disponibilité de Flink a échoué avec le code 1, 12 positions brutes et 16 cellules météo, zéro sortie scorée. Après démarrage des services et des producteurs continus, le contrôle a identifié 30 messages de vols live, 29 identifiants uniques, 29 identifiants scorés et 32 messages météo. Un doublon explique la différence de cardinalité. Aucun identifiant unique ne manquait.

Le job Flink 2574678e96e296a8023a74bd58197b8a était le seul job AeroGuard RUNNING. Dix positions courantes ont été corrélées entre les topics, la météo et les collections MongoDB. La plus récente datait de 22 h 54 min 12 s UTC, soit 54 s. Dans la fenêtre live, 17 observations historiques, 7 prédictions et une alerte. Streamlit AppTest a rendu la carte et les KPI concordants, également contrôlés dans le conteneur dashboard. Le serveur HTTP répondait. Aucun contrôle visuel manuel dans un navigateur.

La première collecte continue a affiché huit avions sans prédiction. Au cycle suivant, le modèle iceberg-ml-20261228T223015Z a notamment prévu 10 366,16 m et 229,71 m/s à 60 s. Les deux valeurs ont été vérifiées dans predictions. Cette preuve valide l’exécution du modèle. Sa précision se mesure sur le jeu de test historique.

## Historique et ML

Le batch a utilisé les deux JSONL historiques normalisés, sans nouvelle collecte. Le contrôle des archives locales a recensé 7 140 fichiers aéronautiques et 3 008 fichiers météo. Le chemin Readsb brut a été testé sur les fixtures synthétiques de l’intégration Iceberg. Les archives réelles complètes n’ont pas été retraitées.

- Bronze a reçu 109 892 positions et 46 080 lignes météo sans identifiant dupliqué.
- Silver a rejeté une position et enrichi les 109 891 autres pour 2 869 avions. Couverture de surface 98,51 %, couverture d’altitude 28,84 %.
- Gold a produit cinq exports Parquet conformes aux tables Iceberg. Les KPI portent sur 119 jours échantillonnés. [Comparaison Python](enrichment_comparison.json) sur 1 089 positions et huit champs sans écart.
- Cohorte commune de 13 396 observations d’entraînement, 6 869 de validation et 8 889 de test. Les quatre régressions ont 6 159 cibles valides en test. Voir [résultats ML](ml_evaluation_final.md), [détails JSON](ml_evaluation_final.json) et [inférence historique](scoring_check.json). Le gain de la météo sur la vitesse est modeste. Aucune interprétation des anomalies en probabilité d’accident.
- Le bundle local ml/models inclut le manifeste et six fichiers joblib ignorés par Git. Le catalogue du conteneur de validation a été copié dans le répertoire Docker vide data/docker_warehouse pour conserver les mêmes chemins internes sous Airflow.

## Commandes exécutées

Les codes sont ceux des dernières exécutions indiquées. Les commandes Python du batch et des tests ont utilisé un conteneur de validation Python 3.11 avec Java 17, PySpark 3.5.3, Iceberg 1.12.0, scikit-learn 1.6.1 et les dépendances de test. Le Python Windows était un alias inexécutable et le Java hôte était en version 26.

| Commande | Code | Résultat |
|---|---:|---|
| `docker compose --profile '*' config -q` | 0 | configuration valide |
| `docker compose up -d --build kafka mongodb flink-jobmanager flink-taskmanager` | 1 | conflit de nom après construction de l’image commune |
| `docker compose up -d --no-build flink-jobmanager flink-taskmanager` | 0 | deux services démarrés |
| `docker compose --profile streaming up -d --build mongo-sink` puis `docker compose exec -T mongo-sink python -m scripts.create_topics` | 0 | trois topics présents, sink reconnecté après démarrage anticipé |
| `docker compose --profile airflow up -d --build airflow` | 0 | scheduler healthy, trois DAGs sans erreur d’import |
| `python -m pytest -q tests/test_iceberg_spark_integration.py --tb=short` avec RUN_ICEBERG_IT=1 | 0 | 1 test réel Spark et Iceberg en 205,13 s |
| `python -m scripts.pipeline run-all` avec AEROGUARD_AVIATION_SOURCE et AEROGUARD_WEATHER_SOURCE à normalized | 0 | toutes les étapes jusqu’au manifeste local |
| `python -m scripts.verify_inputs --require-ready` | 0 | sources, Gold et manifeste présents |
| `python -m scripts.compare_enrichment` et `python -m scripts.check_scoring` | 0 | enrichissement et prédictions A/B vérifiés |
| `python -m pytest -q tests --tb=short --ignore=tests/test_iceberg_spark_integration.py` avec RUN_MONGO_IT=1 et MONGO_URI interne | 0 | 77 réussites en 387,17 s après isolation du test LFS |
| `docker compose --profile airflow exec -T airflow python -m scripts.pipeline gate-models` | 0 | contrôle réussi après correction des droits du groupe sur les sorties générées |
| `docker compose exec -T flink-jobmanager flink run -d -py /opt/flink/usrlib/streaming/flink_job.py` | 0 | une soumission, chargement des six modèles vérifié dans le TaskManager |
| `docker compose --profile live up -d --no-build weather-producer` puis `docker compose --profile live up -d --no-build flight-producer` | 0 | météo publiée avant les vols |
| `docker compose --profile dashboard up -d --no-build dashboard` | 0 | port 8502 après conflit sur 8501 |
| `python -m scripts.check_dashboard` dans dashboard | 0 | rejeu, Gold, ML et orchestration |
| `airflow dags test aeroguard_iceberg_medallion` avec AEROGUARD_DEMO=1, SPARK_DRIVER_MEMORY=1g et SPARK_MASTER=local[1] après `python -m scripts.make_demo_inputs` | 0 | douze tâches, 2 880 positions synthétiques, quatre contrôles et manifeste demo séparé |
| `airflow dags test aeroguard_streaming_monitor` dans airflow | 0 | supervision et vérification live réussies |
| `airflow dags test aeroguard_replay_demo` puis `python -m scripts.check_replay --limit 36` avec AEROGUARD_REPLAY_LIMIT=36 | 0 | 36 événements, 17 avions, 36 correspondances météo, 8 alertes et 19 prédictions. Les 20 premiers événements déjà reçus sont restés uniques |
| `python -m scripts.verify_live_e2e` dans airflow | 0 | PASS et ML PASS |
| `python -m scripts.check_ci_contract` et `git diff --check` | 0 | contrôles locaux |

## Modifications et reprise

- Sources et suivi des traitements dans scripts/verify_inputs.py, scripts/pipeline.py, scripts/stream_health.py, scripts/verify_live_e2e.py et airflow/dags/aeroguard_stream_ops.py.
- Traitement et ML dans lakehouse/iceberg_session.py, lakehouse/medallion.py, ml/train_iceberg.py, ml/evaluate_iceberg.py, scripts/validate_models.py, scripts/compare_enrichment.py et scripts/check_scoring.py.
- Flux dans producers/opensky_client.py, producers/weather_live_producer.py, producers/weather_replay_producer.py, replay/producer.py, scripts/make_demo_inputs.py, scripts/check_replay.py, streaming/flink_job.py, streaming/scoring_core.py et streaming/mongo_sink.py.
- Interface dans dashboard/app.py et dashboard/freshness.py. Tests dans tests/test_live.py, tests/test_mongo_dashboard_it.py, tests/test_pipeline_orchestration.py et tests/test_iceberg_new_pipeline.py.
- Exploitation dans .env.example, docker-compose.yml, scripts/start_live.ps1, scripts/stop_live.ps1, .github/workflows/ci.yml et deploy-full-experimental.yml. Voir [README](../README.md), [diagnostic](diagnostic_initial.md), [architecture](../docs/ARCHITECTURE_FINALE.md) et [commandes PowerShell de démarrage et reprise](../docs/DEMARRAGE_LIVE.md).

Pour revérifier la pile déjà active depuis PowerShell, conserver le port configuré et lancer les contrôles ci-dessous. En cas de panne, vérifier les topics, l’unicité du job et la date des observations avant de relancer les producteurs. Le débit OpenSky dépend du quota.

```powershell
Set-Location D:\aeroguard-platform
$env:DASHBOARD_PORT = "8502"
docker compose --profile '*' ps
docker compose --profile airflow exec -T airflow python -m scripts.stream_health
docker compose --profile airflow exec -T airflow python -m scripts.verify_live_e2e
Get-Content reports\live_e2e.json
```

Ouvrir http://localhost:8502 et choisir live. La fenêtre glissante peut changer les chiffres du rapport. Pour arrêter sans supprimer de volume, utiliser .\scripts\stop_live.ps1.

## Limites

Les trois DAGs ont réussi en exécution de test Airflow. Le batch réel a été exécuté via scripts.pipeline et le DAG batch sur données synthétiques. La planification automatique reste à tester. Les DAGs étaient en pause lors de leur découverte. Les deux scripts Windows ont été analysés syntaxiquement et les opérations exécutées par étapes. Le cycle arrêt et redémarrage complet reste à tester. Les tests locaux ne démontrent pas une disponibilité continue ni une tenue en charge.

Sur GitHub, ouvrir Actions puis CI et Run workflow sur la branche après publication autorisée. Le rejeu synthétique Kafka/Flink/Mongo est manuel. Les PR exécutent les tests isolés, Iceberg et la démonstration sans secret de production. Le déploiement complet reste manuel depuis main, avec l’environnement full-stack, la révision Git comme tag et les contrôles de santé. Aucun push, lancement GitHub Actions ou déploiement distant effectué.

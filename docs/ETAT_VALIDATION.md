# AeroGuard Morocco — Etat de validation du projet complet

Date : 14 decembre 2026. Cette livraison prolonge le projet Iceberg/Flink precedent en y ajoutant les trois DAGs Airflow, la validation et l'evaluation des modeles, la supervision et une documentation deploiement bout en bout.

## Tests executes dans l'environnement de creation

- Relecture de l'archive utilisateur d'origine et du premier projet Iceberg/Flink.
- Syntaxe de tous les modules Python et des DAGs : `python -m compileall -q lakehouse ml streaming producers replay scripts dashboard airflow/dags` — OK.
- Tests automatises : `python -m pytest -q tests/test_iceberg_new_pipeline.py tests/test_pipeline_orchestration.py` — **15 tests reussis**.
- Parmi ces tests : entrainement REEL de modeles scikit-learn sur un tableau SYNTHETIQUE, evaluation holdout, manifeste, validation des modeles, limites API et pointeurs Git LFS (y compris raw).
- Generation de snapshots Readsb/JSON Meteo SYNTHETIQUES et `python -m scripts.pipeline preflight` en mode demo — OK.
- Analyse YAML (`docker-compose.yml`, `configs/*.yaml`, CI) — OK.

## Integration a effectuer sur le poste de l'equipe

- Construction du conteneur Airflow 3.4.x et chargement des 3 DAGs : pas de Docker ici.
- Ecriture/lecture des tables Apache Iceberg avec Spark Java 17 et telechargement du runtime Iceberg : pas de PySpark et JAR dans ce conteneur de creation.
- Kafka + Flink + MongoDB, job PyFlink et reconnections effectives : pas de Docker dans cet environnement.
- API live OpenSky et Open-Meteo / API archives ADS-B Exchange : les acces et autorisations restent a verifier par l'equipe.
- Entrainement sur les 5 Go historiques reels : impossible car les ZIP fournis contiennent des pointeurs Git LFS et non les donnees complettes.
- Accuracy/faux positifs de detection d'incident : aucune verite terrain d'incidents ne permet de chiffrer ces mesures.
- Dependance du streaming a l'ordre des messages meteo/vols : la jointure actuelle est de type processing-time, avec stockage et TTL. Le replay publie d'abord la meteo pour reduire les non-jointures ; l'etat des messages tardifs est a ameliorer pour une exploitation avancee.
- Publication vers un cluster production multi-noeuds : le catalogue Iceberg fourni est un catalogue Hadoop local de demonstration.

## Commandes de verification sur Windows/WSL2

```powershell
python -m pytest -q tests/test_iceberg_new_pipeline.py tests/test_pipeline_orchestration.py
python -m scripts.make_demo_inputs
$env:AEROGUARD_DEMO="1"
python -m scripts.pipeline preflight
# docker compose --profile airflow up -d --build airflow
# UI Airflow -> declencher aeroguard_iceberg_medallion
# docker compose up -d --build kafka mongodb flink-jobmanager flink-taskmanager
# lancer Flink et les autres services en suivant docs/PROCESSUS_COMPLET_AIRFLOW_ML.md
```

Consultez le fichier `docs/PROCESSUS_COMPLET_AIRFLOW_ML.md` pour les etapes detaillees et la comparaison des modeles.

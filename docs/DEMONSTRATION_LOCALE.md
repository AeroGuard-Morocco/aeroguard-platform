# Démonstration locale AeroGuard

## Démarrage Docker Compose pour la soutenance

Depuis la racine du projet dans Bash ou Zsh, avec Docker Desktop démarré.
Le poste de démonstration utilise deux jeux de données distincts.

- **Batch synthétique** pour rejouer les 12 tâches Airflow sans écraser les modèles historiques.
- **Historique** pour la carte, les KPI, le scoring Flink et les contrôles MongoDB.
  Les fichiers JSONL historiques, les exports Gold, les modèles et les rapports locaux
  doivent être présents. Un clone Git seul ne contient pas tous ces artefacts.

### 1. Préparer les services

```bash
docker compose --profile airflow --profile streaming --profile dashboard config -q
docker compose up -d --build kafka mongodb flink-jobmanager flink-taskmanager
docker compose --profile streaming build mongo-sink
docker compose --profile streaming run --rm --no-deps mongo-sink python -m scripts.create_topics
docker compose --profile streaming up -d mongo-sink
AEROGUARD_DEMO=0 docker compose --profile dashboard up -d --build dashboard
AEROGUARD_DEMO=1 docker compose --profile airflow up -d --build airflow
docker compose ps
curl -fsS http://127.0.0.1:8080/api/v2/monitor/health
curl -fsS http://127.0.0.1:8501/_stcore/health
```

Attendre que les quatre services internes Airflow soient `healthy`.
[Airflow](http://localhost:8080) expose les graphes des tâches.
Si une connexion est demandée, consulter localement le fichier
`/opt/airflow/simple_auth_manager_passwords.json.generated` dans le conteneur.
Ne jamais projeter les mots de passe. Les premières constructions et la récupération
du runtime Iceberg nécessitent Internet. Préparer les images avant la séance.

### 2. Exécuter le batch

```bash
docker compose exec -T airflow python -m scripts.make_demo_inputs
docker compose exec -T airflow airflow dags list
docker compose exec -T airflow airflow dags unpause aeroguard_iceberg_medallion
docker compose exec -T airflow airflow dags trigger aeroguard_iceberg_medallion
docker compose exec -T airflow airflow dags list-runs aeroguard_iceberg_medallion
```

Attendre `success` sur la dernière exécution et vérifier les douze tâches dans l'interface.
Ouvrir `reports/demo_pipeline_manifest.json` et vérifier sa date de génération.
Sur le poste hôte, les entrepôts Compose sont `data/docker_demo_warehouse` et
`data/docker_warehouse`. Leurs chemins à l'intérieur du conteneur restent inchangés.

**Sur un nouveau poste sans modèles historiques**, récupérer les fichiers LFS
avec `git lfs pull` et vérifier les droits d'accès aux données. Avant de soumettre
Flink, construire le batch historique en remplaçant le démarrage Airflow par
`AEROGUARD_DEMO=0 docker compose --profile airflow up -d --build airflow`,
puis déclencher le DAG sans générer d'entrées synthétiques. Ce traitement remplace
les exports Gold, les rapports et les modèles historiques. Vérifier
`reports/pipeline_manifest.json`. Un job Flink déjà actif doit être redémarré
pour charger une nouvelle version du modèle.

### 3. Envoyer les données et vérifier le résultat

Dans [Flink](http://localhost:8081), vérifier la présence d'un seul job AeroGuard.
Si nécessaire, suivre la procédure de relance plus bas. Les commandes suivantes
forcent le mode historique uniquement pour le processus de rejeu.

```bash
docker compose exec -T airflow airflow dags unpause aeroguard_streaming_monitor
docker compose exec -T airflow python -m scripts.stream_health
docker compose exec -T -e AEROGUARD_DEMO=0 airflow python -m scripts.pipeline replay-weather
```

Attendre une augmentation de 384 messages météo dans Flink pour le 1er juin 2024.
Le rafraîchissement des compteurs peut prendre une minute. Exécuter ensuite les commandes suivantes.

```bash
docker compose exec -T -e AEROGUARD_DEMO=0 -e AEROGUARD_REPLAY_LIMIT=700 -e AEROGUARD_REPLAY_SPEED=600 airflow python -m scripts.pipeline replay-flights
docker compose exec -T -e AEROGUARD_DEMO=0 airflow python -m scripts.check_replay --date 2024-06-01 --limit 700 --wait 120
docker compose exec -T airflow python -m scripts.stream_health
docker compose exec -T dashboard python -m scripts.check_dashboard
```

Les deux contrôles de flux doivent afficher `"passed": true`, et le dernier
`DASHBOARD_OK`. La vérification Streamlit compare les compteurs à MongoDB, puis
recalcule les quatre KPI historiques depuis les lignes détaillées Gold. Elle contrôle
aussi la cohorte ML et le manifeste historique.

### 4. Montrer le rejeu dans Airflow

Pour utiliser le DAG à la place de l'envoi manuel, lancer les commandes suivantes.
Dans l'interface, décocher **Utiliser les entrées synthétiques** pour ce même rejeu.
Le DAG utilise par défaut 600 positions. Sa cinquième tâche attend jusqu'à 120 secondes
la cohérence des quatre collections MongoDB. La pause de 20 secondes après l'envoi
météo ne garantit pas la jointure. Vérifier aussi le compteur `weather_matches`.

```bash
docker compose exec -T airflow airflow dags unpause aeroguard_replay_demo
docker compose exec -T airflow airflow dags trigger aeroguard_replay_demo --conf '{"synthetic":false,"replay_date":"2024-06-01"}'
docker compose exec -T airflow airflow dags list-runs aeroguard_replay_demo
```

### 5. Interpréter les chiffres et arrêter la démo

Lors de la validation locale du 28 décembre 2026, le batch synthétique a produit
2 880 positions. Les données historiques déjà présentes ont donné les résultats suivants.

| Contrôle | Résultat observé |
| --- | --- |
| Positions historiques et identifiants distincts | 109 892 |
| Journées échantillonnées | 119 |
| Couverture météo au sol / en altitude | 98,5 % / 28,8 % |
| Exports Parquet conformes aux tables Iceberg | 5 sur 5 |
| Observations du jeu de test ML commun | 8 889 |
| Rejeu étendu du 1er juin 2024 | 700 positions et 46 avions |
| Alertes et prédictions pour ces 700 positions | 150 et 643 |

Les compteurs du dashboard portent sur toute la collection du mode sélectionné.
Ils peuvent donc dépasser ceux d'un seul rejeu. Les surfaces cartographiques
OpenStreetMap nécessitent Internet. Consulter les logs en cas d'échec.

```bash
docker compose logs --tail=60 mongo-sink flink-taskmanager dashboard
docker compose --profile airflow --profile streaming --profile dashboard stop
```

La dernière commande arrête la démonstration en conservant les volumes.
GitHub Actions et GHCR restent indépendants de cette exécution locale.

## Variante batch avec Python sur le poste

Utiliser Python 3.11, Java 17 et les dépendances de `requirements-iceberg-flink.txt`.
Les commandes ci-dessous supposent un terminal Bash ou Zsh à la racine du dépôt, avec le venv activé.
Le premier démarrage de Spark nécessite un accès à Maven.

Pour tester les douze étapes avec les données synthétiques, lancer les commandes suivantes.

```bash
python -m scripts.make_demo_inputs
AEROGUARD_DEMO=1 python -m scripts.pipeline run-all
```

Le dernier message doit indiquer `MANIFEST_OK`. Vérifier les quatre contrôles dans
`reports/demo_pipeline_manifest.json`. Ce parcours remplace les sorties de démonstration.
Pour tester le DAG, utiliser le guide Airflow du README. Ne pas lancer deux écritures
simultanées dans le même entrepôt. Iceberg conserve des chemins absolus.
Si le poste et Docker utilisent des chemins différents, utiliser des entrepôts séparés.

## Présenter les observations historiques en cinq minutes

1. **Sources et périmètre, 30 secondes.** Expliquer que les archives contiennent
   des journées échantillonnées. Les intervalles sans captures ne prouvent aucune baisse du trafic.
2. **Orchestration et qualité, une minute.** Ouvrir [Streamlit](http://localhost:8501)
   en configuration historique (`AEROGUARD_DEMO=0`). Montrer la date du manifeste,
   les contrôles Bronze, Silver, Gold et modèles. Le manifeste prouve le passage des
   contrôles. Pour prouver l'exécution par Airflow, montrer aussi le graphe du DAG et son état.
3. **KPI historiques Gold, une minute.** Comparer le nombre de positions Silver au total
   journalier Gold. Distinguer les positions des appareils uniques. Expliquer pourquoi
   la couverture météo en altitude peut être inférieure à celle en surface.
4. **Machine Learning, une minute.** Montrer le nombre de lignes de test dans
   `reports/ml_holdout_evaluation.json`. Comparer les variantes sur les mêmes observations.
   Distinguer prédiction de vitesse ou d'altitude et détection d'anomalies.
   Un score atypique ne démontre aucun danger.
5. **Rejeu, 90 secondes.** Choisir le mode **replay**, afficher la carte puis les alertes
   et les prédictions. Ouvrir [Flink](http://localhost:8081) pour montrer les compteurs
   de messages. Comparer leur évolution avant et après envoi. Un message déjà traité
   peut être ignoré si sa date est antérieure ou égale à la dernière position de l'avion.

## Vérifier le rejeu avant la présentation

Les services Kafka, MongoDB, Flink, le consommateur Mongo et le dashboard doivent être
lancés selon le README. Utiliser les modèles historiques et le même jour et la même
limite pour l'envoi et le contrôle.

```bash
python -m scripts.stream_health
python -m scripts.check_replay --date 2024-06-01 --limit 600
```

Si le premier contrôle échoue, ouvrir Flink et vérifier les jobs. Si aucun job
AeroGuard n'est actif ou en cours de redémarrage, lancer une seule fois la commande suivante.

```bash
docker compose exec -T flink-jobmanager flink run -d -py /opt/flink/usrlib/streaming/flink_job.py
```

Attendre que le job soit actif puis relancer le contrôle de santé. Le job peut relire
les messages conservés dans Kafka. Si MongoDB est vide, suivre la procédure de rejeu
du README. Le contrôle MongoDB seul peut réussir avec les résultats d'un ancien passage.

## Vérifier les DAG sur macOS avec Airflow 3.4.1

Cette procédure utilise le Python du projet pour les tâches Bash et un second
environnement pour Airflow. Les commandes `dags test` exécutent les tâches localement,
sans tester le déclenchement périodique du scheduler. Depuis la racine du dépôt,
après avoir créé les entrées synthétiques, exécuter dans un terminal dédié les commandes suivantes.

```bash
.venv/bin/python -m venv .airflow/runtime
.airflow/runtime/bin/python -m pip install --only-binary=:all: apache-airflow==3.4.1
export AIRFLOW_HOME="$PWD/.airflow/state"
export AIRFLOW__DATABASE__SQL_ALCHEMY_POOL_ENABLED=False
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/airflow/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False AEROGUARD_ROOT="$PWD"
export JAVA_HOME=$(/usr/libexec/java_home -v 17) SPARK_LOCAL_IP=127.0.0.1
export PATH="$PWD/.venv/bin:$PWD/.airflow/runtime/bin:$PATH"
export AEROGUARD_AUTO_COLLECT=0 AEROGUARD_AUTO_WEATHER=0
airflow db migrate
airflow dags list --local
AEROGUARD_DEMO=1 airflow dags test aeroguard_iceberg_medallion
```

Avec les services de streaming actifs et les fichiers historiques disponibles,
utiliser les commandes suivantes. La deuxième commande envoie des messages dans
Kafka et peut mettre à jour MongoDB. Éviter de la répéter pendant la présentation.

```bash
export AEROGUARD_DEMO=0 AEROGUARD_REPLAY_LIMIT=600 AEROGUARD_REPLAY_DATE=2024-06-01
airflow dags test aeroguard_streaming_monitor
AEROGUARD_REPLAY_SPEED=600 airflow dags test aeroguard_replay_demo
python -m scripts.check_replay
```

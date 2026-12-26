# Installation du patch COMPLET : Airflow, Spark/Iceberg, ML, Kafka/Flink, MongoDB, Streamlit

Ne **remplacez jamais** votre repertoire Git par l'archive complete : vous risqueriez de perdre les fichiers de donnees Git LFS et vos propres changements. La solution recommandee est d'appliquer uniquement le **patch** sur votre clone existant.

### 1. Protection du code existant

```powershell
cd D:\aeroguard-platform
git status
git branch backup-avant-airflow-ml
```

Si vous avez des modifications non commitees, commitez-les proprement avant de poursuivre (pas de `git reset --hard`).

### 2. Extraction de la mise a jour

```powershell
Expand-Archive -Path "$env:USERPROFILE\Downloads\AeroGuard_Patch_Complet_Airflow_ML.zip" -DestinationPath 'D:\aeroguard-platform' -Force
cd D:\aeroguard-platform
git diff --stat
git status
```

L'archive patch ne contient pas le dossier `data/`, ni vos identifiants API, ni les fichiers `.joblib` produits localement.

### 3. Recuperer les jeux de donnees et configurer Python

```powershell
git lfs pull
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements-iceberg-flink.txt
python -m pytest -q tests/test_iceberg_new_pipeline.py tests/test_pipeline_orchestration.py
```

### 4. Choisir le mode de test

Pour un parcours complet sans aucun appel API, generer un corpus de test SYNTHETIQUE :

```powershell
Copy-Item .env.example .env
# Modifier .env : AEROGUARD_DEMO=1 et AEROGUARD_MODEL_SUBDIR=demo_models
python -m scripts.make_demo_inputs
docker compose --profile airflow up -d --build airflow
```

Ouvrez http://localhost:8080. Declenchez `aeroguard_iceberg_medallion` puis lisez les 12 taches et les rapports `reports/demo_*`.

### 5. Lancer streaming + tableau de bord

```powershell
docker compose up -d --build kafka mongodb flink-jobmanager flink-taskmanager
docker compose --profile streaming run --rm --no-deps mongo-sink python -m scripts.create_topics
docker compose --profile streaming up -d --build mongo-sink
docker compose exec flink-jobmanager flink run -d -py /opt/flink/usrlib/streaming/flink_job.py
$env:AEROGUARD_DEMO="1"
streamlit run dashboard/app.py
```

**Important :** apres chaque nouvel entrainement, redemarrer le job Flink pour charger les nouveaux modeles. Pour la demo streaming, declencher le DAG manuel `aeroguard_replay_demo` apres verification des services.

### 6. Vraies donnees

Remettre `AEROGUARD_DEMO=0`, `AEROGUARD_MODEL_SUBDIR=models`; recreer Airflow et Flink pour appliquer les variables et executer `git lfs pull` sur le vrai clone. Ne pas activer `AEROGUARD_AUTO_COLLECT` sans verification des droits ADS-B Exchange et des quotas.

L'installation et les details techniques complets sont dans `docs/PROCESSUS_COMPLET_AIRFLOW_ML.md`. L'integration Docker reelle devra etre verifiee par l'equipe sur Windows/WSL2.

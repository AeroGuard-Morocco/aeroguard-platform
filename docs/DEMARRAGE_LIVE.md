# Démarrage Windows

Utiliser Docker Desktop en mode Linux, Compose v2, Git LFS et une connexion réseau. Depuis PowerShell, conserver le fichier local existant.

```powershell
Set-Location D:\aeroguard-platform
if (!(Test-Path .env)) { Copy-Item .env.example .env }
docker version --format '{{.Server.Version}}'
docker compose --profile '*' config -q
$env:DASHBOARD_PORT = "8502"
$env:AEROGUARD_DEMO = "0"
$env:AEROGUARD_MODEL_SUBDIR = "models"
```

Configurer OPENSKY_CLIENT_ID et OPENSKY_CLIENT_SECRET localement dans .env. Éviter la sortie brute de Compose config. Les ports par défaut sont 8501 pour Streamlit, 8080 pour Airflow, 8081 pour Flink, 9092 pour Kafka et 27018 pour MongoDB. Le choix 8502 évite le conflit constaté ici.

## Préparer le bundle

```powershell
docker compose --profile airflow up -d --build airflow
docker compose --profile airflow exec -T airflow python -m scripts.verify_inputs
docker compose --profile airflow exec -T airflow python -m scripts.pipeline run-all
docker compose --profile airflow exec -T airflow python -m scripts.compare_enrichment
```

Vérifier le code de chaque commande. Pour privilégier les JSONL réels déjà normalisés, ajouter les options suivantes après exec -T et avant airflow lors du traitement batch.

```text
-e AEROGUARD_AVIATION_SOURCE=normalized -e AEROGUARD_WEATHER_SOURCE=normalized
```

Le DAG aeroguard_iceberg_medallion suit les étapes de run-all. Relancer à partir de la première tâche en échec puis ses dépendances. Garder le même catalogue Docker et éviter deux traitements simultanés. Après entraînement, recharger le job avant de présenter la nouvelle version.

## Tester le live

```powershell
.\scripts\start_live.ps1
docker compose --profile airflow exec -T airflow python -m scripts.verify_live_e2e
Get-Content reports\live_e2e.json
```

Ouvrir http://localhost:8502 et choisir la carte puis live. Comparer l’heure UTC, le compteur et les positions avec MongoDB. La vue se rafraîchit toutes les dix secondes. Un résultat ML UNVERIFIED appelle un contrôle du bundle et deux observations compatibles du même avion en moins de 181 secondes. Un vol absent ou expiré fait échouer le test live.

## Reprise

Consulter http://localhost:8081 et http://localhost:8080 puis exécuter les contrôles suivants.

```powershell
docker compose --profile '*' ps
docker compose logs --tail 40 flink-taskmanager mongo-sink
docker compose --profile airflow exec -T airflow python -m scripts.stream_health
```

Pour un rejeu historique, déclencher aeroguard_replay_demo avec synthetic désactivé et replay_date fixé à 2024-06-01. Par défaut la limite est de 600 observations. Le contrôle compare les identifiants attendus aux quatre collections. Un rejeu déjà enregistré vérifie leur présence, sans prouver une nouvelle écriture.

Pour arrêter la pile locale, exécuter .\scripts\stop_live.ps1. Les volumes restent en place. Relancer start_live.ps1 après correction. En cas de plusieurs jobs, identifier le job à conserver dans Flink avant toute intervention. Les producteurs continus consomment le quota OpenSky pendant leur fonctionnement.

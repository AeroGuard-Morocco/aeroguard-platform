# Démarrer AeroGuard Professional Edition sous Windows

Depuis PowerShell, avec Docker Desktop en mode Linux et Compose v2, ouvrir D:\aeroguard-platform. Les ports de la session validée sont 8501 pour l’application réelle et 8503 pour la démonstration. Pour une pile déjà active, commencer par consulter son état.

```powershell
Set-Location D:\aeroguard-platform
docker compose --profile '*' config -q
docker compose --profile '*' ps
```

## Démonstration sans clé API

```powershell
$env:DEMO_PORT = "8503"
$env:DASHBOARD_BIND = "127.0.0.1"
$env:AEROGUARD_IMAGE = "aeroguard-dashboard:professional"
docker compose -p aeroguard-professional-demo -f docker-compose.demo.yml build dashboard
docker compose -p aeroguard-professional-demo -f docker-compose.demo.yml up -d --no-build
```

Ouvrir http://127.0.0.1:8503. La base aeroguard_demo est distincte. Le service demo-seed renouvelle uniquement les fixtures synthétiques. Aucun accès à OpenSky, à la base réelle ou au bundle de production ne lui est nécessaire. Les pages Gold et ML indiquent les rapports manquants quand les exports ne sont pas embarqués.

## Pile réelle

Conserver le fichier .env local, configuré depuis .env.example si nécessaire. Renseigner localement OPENSKY_CLIENT_ID et OPENSKY_CLIENT_SECRET. Ne pas imprimer la configuration Compose résolue. Vérifier Git LFS, le bundle, le catalogue et les exports selon le [guide du batch](DEMARRAGE_LIVE.md). Son exemple utilise le port alternatif 8502. Pour cette édition, utiliser 8501 si disponible.

```powershell
$env:DASHBOARD_PORT = "8501"
$env:AEROGUARD_DEMO = "0"
$env:AEROGUARD_MODEL_SUBDIR = "models"
.\scripts\start_live.ps1
```

Sur la pile déjà démarrée, utiliser les commandes suivantes pour actualiser les diagnostics. Le contrôle du rejeu nécessite un historique déjà publié pour la date et la limite choisies.

```powershell
docker compose --profile airflow exec -T airflow python -m scripts.stream_health
docker compose --profile airflow exec -T airflow python -m scripts.verify_live_e2e
docker compose --profile airflow exec -T airflow python -m scripts.check_replay --limit 36
docker compose --profile dashboard exec -T dashboard python -m scripts.check_dashboard
docker compose --profile dashboard exec -T dashboard python -m scripts.benchmark_dashboard
```

- Application et choix LIVE ou REPLAY sur http://127.0.0.1:8501.
- Flink sur http://127.0.0.1:8081. Vérifier un unique job AeroGuard RUNNING et le dernier checkpoint COMPLETED.
- Airflow sur http://127.0.0.1:8080. Activer la supervision uniquement si elle doit tourner périodiquement. Un rapport Kafka trop ancien est explicitement signalé.
- En cas de code d’interface changé mais non visible sous Docker Desktop, relancer `docker compose --profile dashboard up -d --build --no-deps dashboard`. Si seule la carte est vide, vérifier les coordonnées, les filtres, l’âge et l’accès réseau au fond cartographique.
- Consulter [les conventions et la reprise Flink](INTERFACE_PROFESSIONNELLE.md). Éviter une seconde soumission si le job est déjà actif.

## Arrêt local

```powershell
docker compose -p aeroguard-professional-demo -f docker-compose.demo.yml stop
.\scripts\stop_live.ps1
```

Les volumes restent en place. Les producteurs en continu utilisent le quota OpenSky. Pour arrêter uniquement les acquisitions, exécuter `docker compose --profile live stop flight-producer weather-producer`. Après dix minutes sans données récentes le mode LIVE ne montrera plus les positions expirées.

## Périmètre de sécurité

Les interfaces sont locales et n’intègrent pas d’authentification utilisateur. Conserver les liaisons sur la boucle locale. Ne pas publier le tableau de bord, Kafka, MongoDB, Airflow ou Flink sur Internet. Le conteneur du dashboard monte les répertoires nécessaires en lecture seule et n’a pas besoin du fichier .env ni du socket Docker.

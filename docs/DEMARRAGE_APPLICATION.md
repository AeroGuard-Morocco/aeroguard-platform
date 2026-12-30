# AeroGuard Professional Edition

## Vérifier le projet sous macOS

Depuis la racine du dépôt, utiliser Docker Desktop, Java 17 et Python 3.11 dans `.venv` avec les dépendances Spark, Kafka et ML du projet. Préparer les dépendances du dashboard dans un répertoire séparé lors de la première utilisation.

```bash
.venv/bin/python -m pip install --target .venv/m1-deps -r requirements-dashboard.txt mongomock
./scripts/verify_macos.sh
```

Le script attend les historiques normalisés, les exports Gold, les modèles et les rapports du batch local. Il teste Spark avec des données synthétiques, vérifie les prédictions A/B sur les données de test Gold et rejoue deux fois les 100 premières positions historiques dans un MongoDB temporaire. Il contrôle ensuite les indicateurs Streamlit et arrête ce conteneur. Il ne démarre ni les producteurs live ni le job Flink.

Le contrôle de prédiction utilise `reports/ml_holdout_evaluation.json` et écrit dans `data/local_m1/scoring.json`. Les rapports de validation partagés restent inchangés. Un ancien modèle sans champ `sklearn_version` nécessite un nouvel entraînement et une nouvelle évaluation avec la même version de scikit-learn.

## Tester le streaming réel sous macOS

Après les contrôles locaux ci-dessus, utiliser Docker Desktop sur la machine locale, les modèles validés dans `ml/models` et les ports libres du projet. La commande de préparation démarre les services manquants et réutilise le job actif. Elle laisse les conteneurs existants en place.

```bash
./scripts/live_macos.sh --prepare
./scripts/live_macos.sh
```

La seconde commande demande les deux identifiants OpenSky en saisie masquée si les variables ne sont pas déjà définies. Elle effectue huit relevés espacés de deux minutes et demande la météo au démarrage puis au changement d’heure UTC. Ne lancer qu’une session à la fois. La collecte s’arrête après environ quinze minutes. Kafka, MongoDB, Flink, le consommateur et Streamlit restent actifs.

Ouvrir [Streamlit](http://127.0.0.1:8501) en mode live et [Flink](http://127.0.0.1:8081). Depuis macOS, Kafka écoute sur le port 9092 et MongoDB sur le port 27018. Dans Docker, MongoDB écoute sur 27017.

Le dossier `data/live_runs/<horodatage>` affiché au démarrage contient les relevés, `audit.json` pour les identifiants des huit lots et `live_e2e.json` pour la fenêtre de dix minutes du dashboard. Le délai mesuré commence juste avant l’envoi Kafka et se termine à l’horodatage de la première écriture MongoDB. Le contrôle lit les 500 derniers messages par partition. Un trafic concurrent élevé peut sortir des événements de cette fenêtre.

### Test facultatif de reprise

Sur une pile locale dédiée, attendre un checkpoint terminé. Dans un deuxième terminal, indiquer le dossier de la session en cours. La commande interrompt brièvement le traitement du flux en redémarrant le TaskManager.

```bash
read -r dossier
.venv/bin/python -m scripts.check_recovery --restart-taskmanager "$dossier"
```

Le contrôle exige un job AeroGuard unique, une restauration observée après le redémarrage et un nouveau checkpoint terminé. Consulter `recovery.json` puis vérifier les écarts dans `audit.json`. Si une ancienne image a créé un volume de checkpoints inaccessible, vérifier ses droits avec `docker compose exec flink-jobmanager ls -ld /opt/flink/checkpoints`. Pour un répertoire appartenant à root et non accessible en écriture à Flink, utiliser `docker compose exec --user root flink-jobmanager chown flink:flink /opt/flink/checkpoints` avant de relancer la préparation.

## Démarrer sous Windows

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

## Mesurer le débit du rejeu historique

Les deux commandes ci-dessous créent chacune une pile Docker isolée sans ports publiés. Elles ne sollicitent ni OpenSky ni Open-Meteo. Elles lisent les fichiers locaux `data/raw/history_normalized.jsonl`, `data/weather/replay.jsonl` et les modèles de `ml/models`. Utiliser Docker Compose avec la prise en charge de `!reset`. Prévoir la mémoire nécessaire pour une pile supplémentaire si le traitement live est actif.

Depuis la racine du dépôt, construire les images locales si elles sont absentes puis exécuter les tests l’un après l’autre.

```bash
docker compose --profile streaming build flink-jobmanager mongo-sink
./scripts/benchmark_replay.sh
./scripts/benchmark_replay.sh --steady
```

Chaque exécution publie les 384 cellules horaires du 1er janvier 2026 et traite 30 positions de préchauffage. La première augmente le débit puis envoie deux lots sans délai. La seconde maintient trois cadences pendant une minute chacune. Le palier suivant commence après vérification du précédent dans MongoDB. Le lanceur supprime les conteneurs et les volumes de sa pile temporaire à la sortie.

Les résultats sont dans `data/benchmarks/<projet>/results.jsonl`. Pour chaque lot, `rows_per_s` inclut le temps nécessaire à la dernière écriture observée. Le champ `drain_s` indique le temps écoulé entre l’acquittement Kafka du lot et la confirmation de toutes les positions historiques. Comparer les médianes des premier et dernier tiers pour détecter une file d’attente qui s’allonge. Consulter le [rapport de charge](../reports/CHARGE_REPLAY_MACOS.md) pour les mesures locales.

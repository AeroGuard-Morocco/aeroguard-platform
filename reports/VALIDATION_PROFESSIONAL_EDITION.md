# AeroGuard Morocco · Validation Professional Edition

**28 décembre 2026 · Environnement Docker Desktop local · Branche feat/finalisation-streaming-live**

**Flux réel PASS · ML live PASS · KPI Streamlit conformes**. Les [preuves E2E figées](professional_live_2338.json) et [mesures de supervision](professional_health_2338.json) sont conservées séparément des rapports actualisés par Airflow.

![Capture du suivi des vols dans Edge, 1440 × 940](interface_vols.jpg)

La capture précède le dernier test. Les compteurs évoluent avec les nouvelles observations et les expirations.

## Résultats observés

- À 23 h 38 min 56 s UTC, 7 avions courants ont été rapprochés entre OpenSky, les messages Kafka bruts et scorés, la météo, MongoDB et le tableau Streamlit. Dernière position à 23 h 38 min 44 s UTC, âge 12 s. La fenêtre de 600 s contenait 31 observations, 27 prédictions et zéro alerte.
- Le bundle iceberg-ml-20261228T223015Z a produit notamment une prévision à 60 s de 11 180,03 m et 227,36 m/s. Contrôle des deux valeurs dans predictions avec la version du bundle. Ces valeurs ne constituent pas des mesures futures.
- Le contrôle technique de 23 h 38 min 49 s UTC a vu 6 avions avant la collecte suivante. L’échantillon Kafka de la vérification E2E contient 202 messages bruts de vol, 80 météo et 308 scorés en mode live. Une nouvelle soumission Flink a relu les offsets disponibles. Les volumes de messages incluent donc des répétitions et ne représentent pas des avions uniques.
- Job unique 1b21a41034b3aebcad5692684e353ec0. Huit checkpoints terminés, aucun échec à la consultation de 23 h 36. Chemin vérifié sur le volume partagé flink_checkpoints. Les index MongoDB incluent mode, icao24, event_ts pour les trajectoires.
- Rejeu du 1er juin 2024 contrôlé sur 36 événements existants, 17 avions, 36 associations météo, 8 alertes, 19 prédictions et aucun écart. Démonstration isolée sur le port 8503 avec 28 avions fictifs, 140 observations, 4 alertes et 14 prédictions fictives.
- Gold a affiché 109 891 positions sur 119 dates avec 98,5 % de couverture de surface et 28,8 % en altitude. Les métriques A/B viennent du [rapport historique existant](ml_evaluation_final.md). Cette édition a réutilisé le bundle entraîné lors de la validation précédente.

## Quatre lots

1. **Navigation et design.** Le [diagnostic](DIAGNOSTIC_PROFESSIONAL.md) précède la séparation de dashboard/app.py en sept pages Streamlit natives. Thème dans .streamlit/config.toml, composants dans dashboard/components et requêtes dans dashboard/services. AppTest a vérifié l’accueil et la navigation.
2. **Métier.** Les pages flights, anomalies, predictions et historical offrent filtres, trajectoires segmentées, motifs et seuils documentés, comparaison à horizon exact, tableaux et exports. Correction d’une icône invalide détectée par AppTest. Vérification dans Edge de la navigation et de la carte avec le fond géographique chargé. Le filtre de carte est dans la barre latérale.
3. **Backend et supervision.** scripts/kafka_sample.py et scripts/stream_health.py séparent disponibilité et messages. Les sondes directes et le dernier rapport sont réunis dans monitoring.py. streaming/contracts.py filtre les entrées invalides avant partitionnement. producers/delivery.py traite les échecs de livraison signalés par le broker. Mise à jour des producteurs, du scoring, du sink, de Flink et de Compose. Le dashboard utilise des montages ciblés en lecture seule. Les anciens messages sans variantes RF sont lisibles.
4. **Tests et documentation.** Adaptation des contrôles dashboard et E2E et de tests/test_mongo_dashboard_it.py. Ajout des tests Professional et AppTest à la CI. Un échec E2E à 23 h 31 a montré le risque de comparer deux fenêtres glissantes décalées pendant les expirations. La vérification utilise désormais la seconde UTC de lecture de la carte, avec les mêmes contrôles d’identité des positions et des KPI. Les exécutions suivantes ont réussi.

## Commandes et résultats

Commandes Python exécutées dans les conteneurs correspondants. La suite ciblée a utilisé un environnement de validation avec les dépendances dashboard, scikit-learn, pytest, mongomock et confluent-kafka. Le test Mongo réel utilise une base dédiée aeroguard_test_replay.

| Vérification | Code final | Résultat |
|---|---:|---|
| `docker compose --profile '*' config -q` et `docker compose -f docker-compose.demo.yml config -q` | 0 | deux configurations valides |
| `python -m compileall -q dashboard scripts producers streaming airflow/dags tests` | 0 | compilation réussie |
| `python -m scripts.check_ci_contract` et `git diff --check` | 0 | contrats et format vérifiés |
| Suite pytest ci-dessous | 0 | 44 réussites, 16,47 s au dernier passage |
| `python -m scripts.check_dashboard` | 0 | carte, KPI du rejeu et de Gold, cohorte ML et quatre contrôles du manifeste |
| `python -m scripts.benchmark_dashboard` | 0 | 17 avions, cinq réexécutions à chaud |
| `python -m scripts.smoke_demo --attempts 2` dans dashboard | 0 | HTTP disponible, les deux services dashboard sont healthy |
| `airflow dags list-import-errors` | 0 | aucune erreur signalée |
| `airflow dags test aeroguard_streaming_monitor` | 0 | supervision et E2E réussis en 19,27 s |
| `python -m scripts.check_replay --limit 36` | 0 | historique et collections concordants |
| `python -m scripts.verify_live_e2e` | 0 | PASS et ML PASS |

```powershell
docker exec -e RUN_MONGO_IT=1 -e MONGO_URI=mongodb://mongodb:27017 aeroguard-validation python -m pytest -q --tb=short tests/test_professional.py tests/test_ui_professional.py tests/test_live.py tests/test_mongo_dashboard_it.py tests/test_iceberg_new_pipeline.py tests/test_pipeline_orchestration.py tests/test_stream_checks.py tests/test_demo_fixtures.py tests/test_features.py tests/test_replay.py
```

Le conteneur de validation est temporaire. Les tests hors réseau fonctionnent aussi en Python 3.11 avec les dépendances de la CI. Les tests AppTest comprennent Mongo vide, indisponible, observations anciennes et récentes, filtres persistants, absence de bundle, DEMO isolée et absence d’identifiants OpenSky.

## Mesure de performance

Même poste et même collection de rejeu, 17 avions. Moyenne de cinq réexécutions AppTest après échauffement, sans requête de tuiles ni peinture du navigateur.

| Version | Moyenne |
|---|---:|
| Avant migration | 263,73 ms |
| Version intermédiaire avec filtres et Plotly Express | 299,86 ms |
| Traces Scattermap directes, première série | 144,12 ms |
| Image finale reconstruite | 141,14 ms |

Dernières mesures en millisecondes — 194,80, 129,78, 113,44, 160,27 et 107,40. La vue initiale dessinait aussi une trajectoire par défaut, tandis que la nouvelle attend une sélection. Cette différence et la variabilité machine limitent l’attribution du gain au seul code graphique.

## Limites et exploitation

Les signaux des producteurs sont déduits des messages reçus. L’absence de mesure récente ne permet pas de conclure à une panne de l’API. Le test couvre la création des checkpoints, sans simulation de perte du cluster ni restauration forcée. La suite Spark complète et le réentraînement n’ont pas été relancés pour cette refonte. Les workflows GitHub ont été contrôlés localement, sans exécution distante. Aucun push ou déploiement distant. Le prototype reste local et non certifié pour le contrôle aérien.

Voir le [démarrage](../docs/DEMARRAGE_APPLICATION.md) et la [description des pages](../docs/INTERFACE_PROFESSIONNELLE.md). Les producteurs réels restent actifs et consomment le quota OpenSky.

# Migration du flux live AeroGuard

Base locale main c4a41b6c. Aucun AGENTS.md ni patch adsb.lol disponible dans le dépôt. Les cinq fichiers annoncés ont été recréés à partir du contrat en place.

## Recette locale Docker

- Suite pytest dans l'image Airflow, avec Mongo isolé et RUN_MONGO_IT=1. 107 réussites, un test Iceberg ignoré par défaut puis réussi séparément avec RUN_ICEBERG_IT=1. Dépendances temporaires mongomock, sentinels et delta-spark 3.2.0.
- Après ajout de quatre tests et ajustements, 48 tests ciblés réussis, dont routage Kafka des deux fournisseurs, contrat, quotas, reconnexion, interface et régressions du replay. Ces nombres se recouvrent.
- Configurations Compose de base, surcharge adsb.lol, benchmark et démo valides. scripts.check_ci_contract, bash -n et git diff --check réussis.
- Projet Docker temporaire agadsbcheck30 avec ses propres volumes. Un savepoint Flink a été créé en ligne. Premier contrôle avec deux positions réelles, deux correspondances météo de surface et d’altitude, aucune prédiction faute de paire temporelle. Les résultats du contrôle suivant figurent ci-dessous.
- Le contrôle vérifie le serveur HTTP, exécute les pages avec Streamlit AppTest, rapproche Kafka et MongoDB, vérifie les règles et réexécute les modèles sur les features enregistrées. Il ne mesure pas l'erreur de prévision à 60 s.

## Limites

Les mesures dérivées sur 240 s diffèrent de la cadence historique. La précision des modèles et les taux de faux positifs restent à évaluer. La règle de vitesse verticale a été déclenchée sur une fixture. Ne pas en déduire qu'un incident réel a eu lieu. Les migrations AWS, reprise après savepoint, exécution GitHub Actions, audit des accès et analyse des images restent à réaliser. Aucune publication ni intervention sur EC2.

[Commandes Ubuntu, restauration, GitHub Actions et licence](../docs/DEMARRAGE_EC2_ADSBLOL.md). Données © contributeurs [adsb.lol](https://www.adsb.lol/) sous [ODbL 1.0](https://opendatacommons.org/licenses/odbl/1-0/), météo Open-Meteo.


## Contrôle réel du 30 décembre 2026 (UTC)

~~~json
{
  "utc": "2026-12-30T23:35:03+00:00",
  "errors": [],
  "dashboard": true,
  "http_ok": true,
  "window_end_utc": "2026-12-30T23:35:05+00:00",
  "source": "adsb.lol",
  "live_sample": {
    "weather.hourly.raw": 16,
    "aviation.flights.scored": 3,
    "aviation.flights.raw": 3
  },
  "running": 1,
  "recent": 2,
  "latest_ts": 1798673694,
  "latest_utc": "2026-12-30T23:34:54+00:00",
  "latest_age_s": 11,
  "positions_history": 3,
  "alerts": 0,
  "predictions": 1,
  "models": [
    "ready"
  ],
  "matched": 2,
  "weather_surface_matches": 2,
  "weather_upper_matches": 2,
  "rule_alerts": 0,
  "expected_version": "iceberg-ml-20261228T223015Z",
  "matched_event_ids": [
    "16106e382b2c258e3d01ab03e7e3ff0f70fb0f8f43af019f442f17350ef96e29",
    "4a67e02ec5c120aa4d077abeb6f8ba9b4c6074925b1892d63858b99b22f68dbf"
  ],
  "ml": "PASS",
  "prediction_example": {
    "predicted_altitude_m": 11278.090193121694,
    "predicted_velocity_mps": 217.1599661423951,
    "event_id": "4a67e02ec5c120aa4d077abeb6f8ba9b4c6074925b1892d63858b99b22f68dbf",
    "prediction_horizon_s": 60,
    "anomaly_score": 0.4333415166789718,
    "dt_prev_s": 240
  },
  "kpi_match": true,
  "prediction_ui": true,
  "result": "PASS"
}
~~~

## Fichiers modifiés ou créés

- .env.example
- .github/workflows/ci.yml
- .gitignore
- README.md
- dashboard/app.py
- dashboard/freshness.py
- dashboard/services/data.py
- dashboard/views/about.py
- dashboard/views/anomalies.py
- dashboard/views/flights.py
- dashboard/views/monitoring.py
- dashboard/views/overview.py
- dashboard/views/predictions.py
- docker-compose.yml
- producers/flight_producer.py
- scripts/stream_health.py
- scripts/verify_live_e2e.py
- streaming/contracts.py
- streaming/flink_job.py
- streaming/mongo_sink.py
- streaming/scoring_core.py
- docker-compose.adsblol.yml
- docs/DEMARRAGE_EC2_ADSBLOL.md
- producers/adsblol_client.py
- producers/flight_producer_adsblol.py
- reports/VALIDATION_ADSBLOL.md
- scripts/deploy_adsblol.sh
- tests/test_adsblol_client.py

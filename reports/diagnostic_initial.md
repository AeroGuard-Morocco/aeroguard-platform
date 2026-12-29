# Diagnostic initial

P0 — dashboard/app.py accepte tout âge en live. Filtrer par event_ts et source avant pagination. scripts/stream_health.py peut réussir sans aucun vol. Corréler les événements dans les trois topics et Mongo. Aucun bundle local dans ml/models malgré les montages Compose des deux services Flink.

P1 — scripts/verify_inputs.py affiche les absences sans échouer. Réutiliser le preflight. producers/opensky_client.py ne renouvelle pas sur 401. streaming/flink_job.py joint selon la cellule et l’heure à réception sans correction rétroactive. ml/train_iceberg.py mélange les horizons 45–180 s et ne purge pas les cibles de minuit.

P2 — .github/workflows/ci.yml omet le test Spark. deploy-full-experimental démarre Airflow et les services Flink mais laisse le job manuel. requirements.txt et lakehouse/spark_session.py restent liés à Delta historique. Isoler cette pile du chemin Iceberg.

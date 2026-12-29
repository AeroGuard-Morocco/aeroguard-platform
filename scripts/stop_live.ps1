Set-Location (Split-Path $PSScriptRoot)
docker compose --profile live --profile dashboard --profile streaming --profile airflow stop flight-producer weather-producer dashboard mongo-sink flink-taskmanager flink-jobmanager airflow kafka mongodb
exit $LASTEXITCODE

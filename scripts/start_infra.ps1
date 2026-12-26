# AeroGuard dev Windows Docker Desktop + WSL2; do not execute from PowerShell ISE.
$ErrorActionPreference = "Stop"
Set-Location (Split-Path -Parent $PSScriptRoot)
Write-Host "Starting Kafka, MongoDB, Flink cluster ..."
docker compose up -d --build kafka mongodb flink-jobmanager flink-taskmanager
if ($LASTEXITCODE -ne 0) { throw "Docker infrastructure failed" }
Write-Host "Creating Kafka topics ..."
# Run topic creation inside an ephemeral container (no host dependencies required).
# The sink image has confluent-kafka installed and sees the internal broker.
docker compose --profile streaming run --rm --no-deps mongo-sink python -m scripts.create_topics
if ($LASTEXITCODE -ne 0) { throw "Kafka topic creation failed: Kafka may not be ready yet; retry this command." }
Write-Host "Starting long-running MongoDB sink ..."
docker compose --profile streaming up -d --build mongo-sink
if ($LASTEXITCODE -ne 0) { throw "MongoDB sink failed" }
Write-Host "Submit ONE job to Flink; check http://localhost:8081 for existing running jobs first."
Write-Host "docker compose exec flink-jobmanager flink run -d -py /opt/flink/usrlib/streaming/flink_job.py"
Write-Host "Start Airflow: docker compose --profile airflow up -d --build airflow"

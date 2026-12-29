$ErrorActionPreference = "Stop"
Set-Location (Split-Path $PSScriptRoot)
function Invoke-AeroCompose {
    docker compose --profile streaming --profile airflow --profile live --profile dashboard @args
    if ($LASTEXITCODE -ne 0) { throw "Echec Docker Compose ($LASTEXITCODE) $args" }
}
function Get-AeroJobs {
    $overview = Invoke-RestMethod "http://localhost:8081/jobs/overview" -TimeoutSec 5
    $overview.jobs | Where-Object {
        $_.name -eq "AeroGuard Kafka-Weather-ML-Flink" -and $_.state -notin @("FAILED","CANCELED","FINISHED")
    }
}
docker version --format '{{.Server.Version}}'
if ($LASTEXITCODE -ne 0) { throw "Docker Desktop indisponible" }
if (!(Test-Path .env)) { throw "Configurer .env" }
Invoke-AeroCompose config -q
$config = docker compose --profile live --profile dashboard --profile airflow --profile streaming config --format json | ConvertFrom-Json
$auth = $config.services.'flight-producer'.environment
if (!$auth.OPENSKY_CLIENT_ID -or !$auth.OPENSKY_CLIENT_SECRET) { throw "Identifiants OpenSky absents" }
if ($config.services.dashboard.environment.AEROGUARD_DEMO -ne '0' -or
    $config.services.'flink-taskmanager'.environment.AEROGUARD_MODEL_DIR -ne '/opt/flink/usrlib/ml/models') {
    throw "Mode reel et ml/models requis"
}
$port = $config.services.dashboard.ports[0].published
Invoke-AeroCompose build airflow mongo-sink flink-jobmanager dashboard
Invoke-AeroCompose run --rm --no-deps airflow python -m scripts.verify_inputs --require-ready
Invoke-AeroCompose run --rm --no-deps airflow python -m scripts.pipeline gate-models
Invoke-AeroCompose up -d --no-build kafka mongodb flink-jobmanager flink-taskmanager airflow
Invoke-AeroCompose run --rm --no-deps mongo-sink python -m scripts.create_topics
Invoke-AeroCompose up -d --no-build mongo-sink
for ($i=0; $i -lt 60; $i++) {
    try { $jobs = @(Get-AeroJobs); break } catch { Start-Sleep 2 }
}
if ($i -eq 60) { throw "REST Flink indisponible" }
if ($jobs.Count -gt 1) { throw "Plusieurs jobs AeroGuard" }
if (!$jobs.Count) {
    Invoke-AeroCompose exec -T flink-jobmanager flink run -d -py /opt/flink/usrlib/streaming/flink_job.py
}
for ($i=0; $i -lt 60; $i++) {
    $jobs = @(Get-AeroJobs)
    if ($jobs.Count -eq 1 -and $jobs[0].state -eq "RUNNING") { break }
    Start-Sleep 2
}
if ($i -eq 60) { throw "Flink non operationnel" }
Invoke-AeroCompose up -d --no-build weather-producer
for ($i=0; $i -lt 60; $i++) {
    $weather = docker compose --profile live logs --tail 1 weather-producer
    if ($weather -match "Meteo publiee: [1-9]") { break }
    Start-Sleep 3
}
if ($i -eq 60) { throw "Aucune publication meteo confirmee" }
Invoke-AeroCompose up -d --no-build flight-producer dashboard
Write-Host "Streamlit http://localhost:$port  Flink http://localhost:8081  Airflow http://localhost:8080"
for ($i=0; $i -lt 6; $i++) {
    Start-Sleep 25
    docker compose --profile airflow exec -T airflow python -m scripts.verify_live_e2e
    if ($LASTEXITCODE -eq 0) { return }
}
throw "Echec live. Consulter reports/live_e2e.json et docker compose logs --tail 40 mongo-sink"

param([switch]$Rebuild)

$ErrorActionPreference = "Stop"

$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$composeFile = Join-Path $repoRoot "compose.yaml"
$envFile = Join-Path $repoRoot ".env"
$envExample = Join-Path $repoRoot ".env.example"

if (-not (Test-Path -LiteralPath $envFile)) {
    Copy-Item -LiteralPath $envExample -Destination $envFile
    throw "Created .env from .env.example. Set the required secrets in .env, then run this script again."
}

$settings = @{}
Get-Content -LiteralPath $envFile | ForEach-Object {
    if ($_ -match '^\s*([^#=\s]+)\s*=\s*(.*)\s*$') {
        $settings[$matches[1]] = $matches[2].Trim('"').Trim("'")
    }
}

$projectName = $settings["COMPOSE_PROJECT_NAME"]
if ([string]::IsNullOrWhiteSpace($projectName)) {
    $projectName = "atmosync"
}
if ($projectName -notmatch '^[a-z0-9][a-z0-9_-]*$') {
    throw "COMPOSE_PROJECT_NAME must contain only lowercase letters, digits, hyphens, and underscores."
}

$requiredSecrets = @(
    "POSTGRES_PASSWORD",
    "SUPERSET_DB_PASSWORD",
    "ATMOSYNC_API_KEY",
    "SUPERSET_META_PASSWORD",
    "SUPERSET_SECRET_KEY",
    "SUPERSET_ADMIN_PASSWORD"
)
foreach ($name in $requiredSecrets) {
    $value = $settings[$name]
    if ([string]::IsNullOrWhiteSpace($value) -or $value.StartsWith("REPLACE_")) {
        throw "Set $name in .env to a unique secret before deployment."
    }
}

function Invoke-Compose {
    docker compose --project-name $projectName --project-directory $repoRoot -f $composeFile @args
    if ($LASTEXITCODE -ne 0) {
        throw "Docker Compose failed with exit code $LASTEXITCODE."
    }
}

function Wait-Healthy([string]$service, [int]$timeoutSeconds = 240) {
    $deadline = (Get-Date).AddSeconds($timeoutSeconds)
    while ((Get-Date) -lt $deadline) {
        $containerId = docker compose --project-name $projectName --project-directory $repoRoot -f $composeFile ps -q $service
        if ($LASTEXITCODE -eq 0 -and -not [string]::IsNullOrWhiteSpace($containerId)) {
            $state = docker inspect $containerId.Trim() --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}'
            if ($LASTEXITCODE -eq 0 -and $state.Trim() -eq "healthy") {
                Write-Host "$service is healthy"
                return
            }
            if ($LASTEXITCODE -eq 0 -and $state.Trim() -in @("unhealthy", "exited", "dead")) {
                docker compose --project-name $projectName --project-directory $repoRoot -f $composeFile logs --tail 80 $service
                throw "$service entered state '$($state.Trim())'."
            }
        }
        Start-Sleep -Seconds 3
    }
    docker compose --project-name $projectName --project-directory $repoRoot -f $composeFile logs --tail 80 $service
    throw "$service did not become healthy within $timeoutSeconds seconds."
}

Invoke-Compose config --quiet
 $requiredImages = @(
    "$($projectName)-api:latest",
    "$($projectName)-worker:latest",
    "$($projectName)-superset:latest",
    "$($projectName)-superset-init:latest",
    "$($projectName)-superset-worker:latest",
    "$($projectName)-superset-worker-beat:latest"
)
$needBuild = $Rebuild.IsPresent
if (-not $needBuild) {
    foreach ($imageName in $requiredImages) {
        docker image inspect $imageName --format '{{.Id}}' *> $null
        if ($LASTEXITCODE -ne 0) {
            $needBuild = $true
            break
        }
    }
}
if ($needBuild) {
    Invoke-Compose build
}
Invoke-Compose up -d

foreach ($service in @("backend-postgres", "backend-redis", "kafka", "api", "worker", "superset-db", "superset-redis", "superset", "superset-worker", "superset-worker-beat")) {
    Wait-Healthy $service
}

$migrations = Get-ChildItem -LiteralPath (Join-Path $repoRoot "db\migrations") -Filter "*.sql" | Sort-Object Name
foreach ($migration in $migrations) {
    Write-Host "Applying $($migration.Name)"
    Get-Content -LiteralPath $migration.FullName -Raw |
        docker compose --project-name $projectName --project-directory $repoRoot -f $composeFile exec -T backend-postgres sh -c 'psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
    if ($LASTEXITCODE -ne 0) {
        throw "Migration $($migration.Name) failed."
    }
}

docker compose --project-name $projectName --project-directory $repoRoot -f $composeFile exec -T backend-postgres sh /docker-entrypoint-initdb.d/20-create-reader.sh
if ($LASTEXITCODE -ne 0) {
    throw "Creating or updating the read-only Superset role failed."
}

docker compose --project-name $projectName --project-directory $repoRoot -f $composeFile exec -T backend-postgres sh /docker-entrypoint-initdb.d/60-grant-reader-views.sh
if ($LASTEXITCODE -ne 0) {
    throw "Granting read-only access to the marts failed."
}

$curatedDataset = Join-Path $repoRoot "data\processed\kaggle_smart_logistics_1000.csv"
if (-not (Test-Path -LiteralPath $curatedDataset)) {
    throw "The curated Kaggle dataset is missing: $curatedDataset"
}
$workspaceMount = "${repoRoot}:/workspace:ro"
Invoke-Compose run --rm --no-deps --volume $workspaceMount --workdir /workspace api `
    python /workspace/python/import_kaggle_dataset.py `
    --input /workspace/data/processed/kaggle_smart_logistics_1000.csv

Invoke-Compose run --rm --no-deps --volume $workspaceMount --workdir /workspace api `
    python /workspace/python/seed_demo_fleet.py `
    --input /workspace/data/processed/kaggle_smart_logistics_1000.csv

if ($settings["DEMO_SIMULATOR_ENABLED"] -eq "true") {
    Invoke-Compose --profile demo up -d demo-simulator
} else {
    $demoSimulator = docker compose --project-name $projectName --project-directory $repoRoot -f $composeFile --profile demo ps -q demo-simulator
    if ($LASTEXITCODE -eq 0 -and -not [string]::IsNullOrWhiteSpace($demoSimulator)) {
        Invoke-Compose --profile demo stop demo-simulator
    }
}

$payload = @{
    username = $settings["SUPERSET_DB_USER"]
    password = $settings["SUPERSET_DB_PASSWORD"]
    host = "backend-postgres"
    port = 5432
    database = $settings["POSTGRES_DB"]
}
if (-not [string]::IsNullOrWhiteSpace($settings["SNOWFLAKE_ACCOUNT"])) {
    $snowflakeKeys = @("SNOWFLAKE_USERNAME", "SNOWFLAKE_PASSWORD", "SNOWFLAKE_ROLE", "SNOWFLAKE_WAREHOUSE", "SNOWFLAKE_DATABASE", "SNOWFLAKE_SCHEMA")
    foreach ($name in $snowflakeKeys) {
        if ([string]::IsNullOrWhiteSpace($settings[$name]) -or $settings[$name].StartsWith("REPLACE_")) {
            throw "SNOWFLAKE_ACCOUNT is set, so $name is also required."
        }
    }
    $payload.snowflake = @{
        account = $settings["SNOWFLAKE_ACCOUNT"]
        username = $settings["SNOWFLAKE_USERNAME"]
        password = $settings["SNOWFLAKE_PASSWORD"]
        role = $settings["SNOWFLAKE_ROLE"]
        warehouse = $settings["SNOWFLAKE_WAREHOUSE"]
        database = $settings["SNOWFLAKE_DATABASE"]
        schema = $settings["SNOWFLAKE_SCHEMA"]
    }
}

$payloadJson = $payload | ConvertTo-Json -Depth 5 -Compress
$payloadJson |
    docker compose --project-name $projectName --project-directory $repoRoot -f $composeFile exec -T superset python /app/atmosync/superset_register.py
if ($LASTEXITCODE -ne 0) {
    throw "Superset database and dataset registration failed."
}

Invoke-Compose exec -T superset python /app/atmosync/create_superset_dashboards.py
Write-Host "AtmoSync backend and six analytics dashboards are ready."
Write-Host "Superset: http://localhost:$($settings['SUPERSET_PORT'])"
Write-Host "API docs: http://localhost:$($settings['API_PORT'])/api/docs"
Write-Host "Live monitoring: http://localhost:$($settings['SUPERSET_PORT'])/superset/dashboard/atmosync-live-container-monitoring/"
Write-Host "Weather and shipment insights: http://localhost:$($settings['SUPERSET_PORT'])/superset/dashboard/atmosync-weather-shipment-insights/"

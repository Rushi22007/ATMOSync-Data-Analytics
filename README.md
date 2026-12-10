# AtmoSync Data Analytics

AtmoSync is a cold-chain shipment monitoring and analytics platform. It ingests container telemetry, evaluates operational risk, estimates shipment-level financial opportunities, and presents the results in Apache Superset.

## What is included

- FastAPI ingestion API with API-key protection.
- Kafka event stream and a worker that validates telemetry, calculates risk, creates alerts, and refreshes PostgreSQL marts.
- PostgreSQL data store with separate application and read-only Superset roles.
- Apache Superset with six dashboards for executive, health, risk, finance, live monitoring and weather/shipment analysis.
- An opt-in demo sensor stream for keeping illustrative fleet readings fresh during local demonstrations.

## Dashboards

| Dashboard | Focus |
|---|---|
| Executive Overview | Fleet count, health, alerts, risk and daily operational activity |
| Container Health Analytics | Temperature, humidity, vibration, freshness and sensor anomalies |
| Risk Intelligence | Risk classes, threshold deviations and priority containers |
| Financial Arbitrage | Contract versus market values, estimated losses and net opportunities |
| Live Container Monitoring | Container GPS map, tracking details, sensor freshness, alerts and route flow |
| Weather & Shipment Insights (optional) | City/country weather and shipment summary views |

Operational dashboards use curated PostgreSQL marts. External weather and shipment summary views are optional and are not the live sensor feed. Current telemetry and historical logistics observations are combined in a shared event mart with a `record_type` field so charts can distinguish the two periods.

The dashboards include 1,000 historical observations from the [Smart Logistics Supply Chain Dataset](https://www.kaggle.com/datasets/ziya07/smart-logistics-supply-chain-dataset). Source transaction amounts have no declared currency, source delay flags are not predictions, and source GPS coordinates are not valid routes. The live map uses current operational readings. The deployment loader creates ten clearly identified demo containers with illustrative city-to-city routes and source-derived latest sensor values; vibration is simulated. Do not present demo locations as carrier or device GPS. The deployment script applies migrations, loads historical records idempotently, provisions the demo fleet, and refreshes Superset datasets/charts. For a continuously refreshed local demonstration, set `DEMO_SIMULATOR_ENABLED=true` in `.env`; it publishes simulated sensor readings every ten minutes and is disabled by default for deployments using real devices. See [data/README.md](data/README.md) for data attribution and limitations.

## Start on Windows

Requirements: Docker Desktop using the Linux engine and PowerShell.

```powershell
Copy-Item .env.example .env
```

Replace every `REPLACE_...` value in `.env` with unique secrets. Keep `.env` local; it is ignored by Git and excluded from Docker build contexts. Start the services and provision Superset datasets and dashboards:

```powershell
.\scripts\deploy.ps1
```

For a clean rebuild after changing Dockerfiles:

```powershell
.\scripts\deploy.ps1 -Rebuild
```

Generate clearly labeled demonstration records when you need sample charts:

```powershell
docker compose --profile tools run --rm simulator
```

This one-shot simulator writes synthetic data; it does not represent live customer telemetry. To continuously refresh the seeded demo fleet, set `DEMO_SIMULATOR_ENABLED=true` before running `.\scripts\deploy.ps1`. Leave it disabled when real devices supply telemetry.

## Local addresses

- Superset: `http://localhost:8090` on a clean clone; this workstation copy uses `8092` because another local Superset stack owns `8090`.
- API health: `http://localhost:8001/api/health` on a clean clone.
- API documentation: `http://localhost:8001/api/docs` on a clean clone.

Ports are configurable in `.env`. This workstation copy uses Superset `8092`, API `8002`, and PostgreSQL `5435` so it can run alongside the existing local stack. Superset binds to localhost by default. For same-network team access, set `SUPERSET_BIND_ADDRESS=0.0.0.0` in `.env` and share `http://<workstation-private-ip>:<SUPERSET_PORT>` only with teammates on a trusted LAN. Keep API and database ports bound to localhost, use Superset authentication, and do not expose these development ports to the public internet. All data-bearing API endpoints require a bearer token; `/api/health` remains available for container health checks.

The workstation Superset process defaults to one Gunicorn worker with 20 threads to avoid duplicating Superset initialization and memory use on a small Docker Desktop allocation. Increase `GUNICORN_WORKERS` only when measurements show that concurrent dashboard users are queuing and the host has spare CPU and memory. A load balancer is useful only after running multiple healthy Superset instances behind shared metadata and cache services; it does not make an individual chart query faster.

## Data sources

The PostgreSQL marts power the operational dashboards. The API accepts container and shipment metadata, timestamped sensor readings, and market-price updates. GPS fields are required for map points; containers without valid coordinates are omitted rather than assigned guessed locations.

The optional Snowflake integration expects these read-only views in the configured schema:

- `CITY_WEATHER_SUMMARY`
- `COUNTRY_WEATHER_SUMMARY`
- `SHIPMENT_OVERVIEW`
- `SHIPMENT_RISK_SUMMARY`
- `SHIPMENT_ZONE_SUMMARY`

Leave the Snowflake settings blank to skip Snowflake. Never commit `.env`, passwords, API keys, or Snowflake credentials.

To regenerate the curated sample from the versioned Kaggle source archive:

```powershell
New-Item -ItemType Directory -Force data/raw | Out-Null
Invoke-WebRequest -Uri "https://www.kaggle.com/api/v1/datasets/download/ziya07/smart-logistics-supply-chain-dataset" -OutFile "data/raw/smart-logistics-supply-chain-dataset.zip"
Expand-Archive -LiteralPath "data/raw/smart-logistics-supply-chain-dataset.zip" -DestinationPath "data/raw" -Force
python python/prepare_kaggle_dataset.py
```

## Analytics notes

Risk scoring is a configured threshold heuristic, not a trained predictive model. Spoilage loss and arbitrage values are estimates based on supplied shipment and price inputs. Snowflake views are aggregate snapshots and should not be presented as live per-container telemetry or daily time series.

## Reference

The sensor-streaming concept was informed by the public [Data-analyst-Infotact repository](https://github.com/Subodh-kumar007/Data-analyst-Infotact). That repository has no declared license; its code and assets are not included here. The separate CogniStream developer-analytics project from that repository is outside AtmoSync's scope.

## Standalone micro-climate preview

Open `index.html` in a browser to view the interactive container-level
temperature and humidity preview. It is a standalone static page with
illustrative sample data, separate from the live API and Superset dashboards.
Its spoilage-risk estimates and commodity thresholds are not operationally
validated; calibrate them against validated handling guidance and actual
shipment data before operational use.

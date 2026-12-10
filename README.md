# AtmoSync Data Analytics

AtmoSync is a cold-chain shipment monitoring and analytics platform. It ingests container telemetry, evaluates operational risk, estimates shipment-level financial opportunities, and presents the results in Apache Superset.

## What is included

- FastAPI ingestion API with API-key protection.
- Kafka event stream and a worker that validates telemetry, calculates risk, creates alerts, and refreshes PostgreSQL marts.
- PostgreSQL data store with separate application and read-only Superset roles.
- Apache Superset with five operational dashboards and an optional Snowflake summary dashboard.
- A demo simulator that creates clearly identified synthetic shipments and sensor readings.

## Dashboards

| Dashboard | Focus |
|---|---|
| Executive Overview | Fleet count, health, alerts, risk and daily operational activity |
| Container Health Analytics | Temperature, humidity, vibration, freshness and sensor anomalies |
| Risk Intelligence | Risk classes, threshold deviations and priority containers |
| Financial Arbitrage | Contract versus market values, estimated losses and net opportunities |
| Live Container Monitoring | Latest container status, GPS map, sensor freshness, alerts and route flow |
| Snowflake Data Intelligence (optional) | Weather and shipment summary views from Snowflake |

Operational dashboards use curated PostgreSQL marts. Snowflake summary views are optional and are not the live sensor feed.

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

The simulator writes synthetic data; it does not represent live customer telemetry.

## Local addresses

- Superset: `http://localhost:8091`
- API health: `http://localhost:8001/api/health`
- API documentation: `http://localhost:8001/api/docs`

Ports are configurable in `.env`. This workstation copy uses Superset `8092`, API `8002`, and PostgreSQL `5435` so it can run alongside the existing local stack. A clean clone uses the defaults above. Superset binds to localhost by default. For same-network team access, set `SUPERSET_BIND_ADDRESS=0.0.0.0` in `.env` and share `http://<workstation-private-ip>:<SUPERSET_PORT>` with teammates on the trusted LAN. Keep API and database ports bound to localhost, use Superset authentication, and do not expose these development ports to the public internet.

## Data sources

The PostgreSQL marts power the operational dashboards. The API accepts container and shipment metadata, timestamped sensor readings, and market-price updates. GPS fields are required for map points; containers without valid coordinates are omitted rather than assigned guessed locations.

The optional Snowflake integration expects these read-only views in the configured schema:

- `CITY_WEATHER_SUMMARY`
- `COUNTRY_WEATHER_SUMMARY`
- `SHIPMENT_OVERVIEW`
- `SHIPMENT_RISK_SUMMARY`
- `SHIPMENT_ZONE_SUMMARY`

Leave the Snowflake settings blank to skip Snowflake. Never commit `.env`, passwords, API keys, or Snowflake credentials.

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

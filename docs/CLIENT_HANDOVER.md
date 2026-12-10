# Client handover: AtmoSync

## Delivered

AtmoSync provides a Dockerized sensor-ingestion and analytics stack with Apache Superset dashboards for fleet operations, container health, risk, financial opportunities, and live GPS monitoring. Snowflake summary analytics are optional.

## Start the local demo

1. Confirm Docker Desktop is running with its Linux engine.
2. In `C:\AtmoSync`, review the local `.env` file. It is ignored by Git and must not be sent to the repository.
3. Start/provision the stack with `.\scripts\deploy.ps1`.
4. Add synthetic demo data with `docker compose --profile tools run --rm simulator`.
5. Open Superset at `http://localhost:8092` for this workstation copy. Use the local `SUPERSET_ADMIN_USERNAME` and `SUPERSET_ADMIN_PASSWORD` values from `.env`.

The demo simulator creates synthetic records. Replace it with the client's approved telemetry feed before using dashboard values for operational decisions.

## Data required for live operations

- Container ID, product, route origin/destination, shipment status and quantity.
- Timestamped temperature, humidity and vibration readings.
- Current latitude/longitude for map points; origin/destination coordinates can be supplied for route context.
- Product-specific operating thresholds and alert rules.
- Contract and market prices, currency, shipment costs and any approved spoilage assumptions for financial estimates.
- Data dictionary, units, timezone, update cadence and retention requirements.

## Access and security

The default host binding is localhost-only. The local dashboard URL is not a team-wide share link. For a team handover, deploy behind the organization's approved authenticated HTTPS access path; do not expose the development Compose ports directly to the internet.

Keep all passwords, API keys and Snowflake connection values in a protected `.env` or secret manager. The public repository contains only `.env.example` placeholders.

## Known model limits

Risk scores are rule-based thresholds. Financial recovery, spoilage loss and arbitrage are estimates, not guaranteed outcomes. Snowflake source views are aggregate snapshots and do not replace the live, timestamped sensor feed.
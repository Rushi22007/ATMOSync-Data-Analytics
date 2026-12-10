# Kaggle sample data

## Source

- Dataset: [Smart Logistics Supply Chain Dataset](https://www.kaggle.com/datasets/ziya07/smart-logistics-supply-chain-dataset)
- Creator: Ziya (`ziya07`)
- Version: 1, accessed 2026-12-10
- License reported by Kaggle metadata: CC0: Public Domain
- The downloaded source file is kept locally under `data/raw/` and excluded from Git. The standardized 1,000-row sample and its manifest are in `data/processed/`.

## Grain and cleaning

One row is one timestamped source observation, not one distinct shipment or container. The sample has 1,000 observations and 10 source asset IDs from 2024. The preparation script validates required columns, timestamps, numeric values and ranges, removes exact duplicate source rows, standardizes category labels, maps the literal `None` delay reason to a missing value, and assigns stable IDs using the source CSV row order. It does not infer missing operational facts or reconcile contradictory source fields.

The source `Shipment_Status` and `Logistics_Delay` fields disagree on 216 rows. They are preserved as separate fields; charts distinguish status from the observed delay flag. `Logistics_Delay` is an input label, not a prediction. Timestamps have no declared timezone. Transaction amounts have no declared currency, so charts say “source units.”

## Interpretation limits

The source has no product or cold-chain setpoints, vibration, contract prices, market prices, origin or destination. Its 18–30 °C temperature range is shown as a reported environmental reading only; no spoilage probability, cold-chain compliance, arbitrage value, or predicted loss is calculated from it. The reported GPS coordinates range across nearly the full globe for each asset, so this static sample is not treated as a live track or a route map. The live dashboard's world map continues to use AtmoSync's own telemetry mart.

These are Kaggle sample records for dashboard demonstration and analysis. They are not current AtmoSync customer shipments or a live sensor feed.

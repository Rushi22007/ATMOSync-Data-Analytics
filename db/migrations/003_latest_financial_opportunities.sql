CREATE OR REPLACE VIEW "MART_FINANCIAL_ARBITRAGE_LATEST" AS
SELECT DISTINCT ON (container_id, product, destination, currency) *
FROM "MART_FINANCIAL_ARBITRAGE"
ORDER BY container_id, product, destination, currency, calculated_at DESC, opportunity_id;

CREATE OR REPLACE VIEW "MART_EXECUTIVE_OVERVIEW" AS
SELECT
    COUNT(*)::BIGINT AS total_containers,
    COUNT(*) FILTER (WHERE container_status = 'in_transit')::BIGINT AS in_transit_containers,
    COUNT(*) FILTER (WHERE health_status = 'healthy')::BIGINT AS healthy_containers,
    COALESCE(ROUND(100.0 * COUNT(*) FILTER (WHERE health_status = 'healthy') / NULLIF(COUNT(*), 0), 2), 0) AS health_rate_pct,
    COUNT(*) FILTER (WHERE health_status = 'warning')::BIGINT AS warning_containers,
    COUNT(*) FILTER (WHERE health_status = 'critical')::BIGINT AS critical_containers,
    COUNT(*) FILTER (WHERE health_status IN ('stale', 'no_data'))::BIGINT AS stale_or_unmonitored_containers,
    COALESCE(ROUND(AVG(risk_score)::NUMERIC, 2), 0) AS average_risk_score,
    COALESCE(SUM(open_alert_count), 0)::BIGINT AS open_alerts,
    (SELECT COUNT(*)::BIGINT FROM "MART_FINANCIAL_ARBITRAGE_LATEST") AS priced_opportunities,
    COALESCE((SELECT SUM(net_opportunity) FROM "MART_FINANCIAL_ARBITRAGE_LATEST" WHERE net_opportunity > 0), 0)::NUMERIC(16, 2) AS positive_net_opportunity,
    NOW() AS refreshed_at,
    COALESCE(SUM(shipment_value), 0)::NUMERIC(18, 2) AS total_financial_exposure
FROM "MART_LIVE_MONITORING";

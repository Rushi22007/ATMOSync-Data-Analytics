CREATE OR REPLACE VIEW "MART_FINANCIAL_ARBITRAGE_BRIDGE" AS
SELECT
    currency,
    component,
    amount,
    sort_order
FROM (
    SELECT
        currency,
        '01 Gross market spread'::TEXT AS component,
        SUM(gross_market_spread)::NUMERIC(18, 2) AS amount,
        1 AS sort_order
    FROM "MART_FINANCIAL_ARBITRAGE_LATEST"
    GROUP BY currency

    UNION ALL

    SELECT
        currency,
        '02 Expected spoilage loss'::TEXT AS component,
        -SUM(expected_spoilage_loss)::NUMERIC(18, 2) AS amount,
        2 AS sort_order
    FROM "MART_FINANCIAL_ARBITRAGE_LATEST"
    GROUP BY currency

    UNION ALL

    SELECT
        currency,
        '03 Logistics cost'::TEXT AS component,
        -SUM(logistics_cost)::NUMERIC(18, 2) AS amount,
        3 AS sort_order
    FROM "MART_FINANCIAL_ARBITRAGE_LATEST"
    GROUP BY currency
) AS bridge;

-- rodrigo9541 · 2026-05-28
-- Diario de bordo: a pipeline joga receita por minuto no BigQuery. Essa view
-- enrola pra receita diaria por pais, que e o que o dashboard consome. Particionei
-- a tabela por data e clusterizei por pais, entao a query varre quase nada (= barato).

CREATE OR REPLACE VIEW `analytics.daily_revenue` AS
SELECT
    DATE(window_start)                 AS day,
    country,
    ROUND(SUM(revenue_usd), 2)         AS revenue_usd
FROM `analytics.revenue_per_minute`
GROUP BY day, country;

-- The underlying table is created partitioned + clustered so scans stay cheap:
-- CREATE TABLE `analytics.revenue_per_minute` (
--     country STRING, revenue_usd FLOAT64, window_start TIMESTAMP
-- ) PARTITION BY DATE(window_start) CLUSTER BY country;

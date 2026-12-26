-- Pairs and days where gold and silver disagree. Must return no rows.
WITH silver AS (
    SELECT currency_pair, event_timestamp::DATE AS day,
           sum(base_amount) AS volume, count(*) AS trade_count
    FROM lake.silver_fx_trade
    GROUP BY ALL
), gold AS (
    SELECT currency_pair, minute::DATE AS day,
           sum(volume) AS volume, sum(trade_count) AS trade_count
    FROM lake.gold_pair_minute
    GROUP BY ALL
)
SELECT currency_pair, day,
       silver.trade_count AS silver_trades, gold.trade_count AS gold_trades,
       silver.volume AS silver_volume, gold.volume AS gold_volume
FROM silver FULL JOIN gold USING (currency_pair, day)
WHERE silver.trade_count IS DISTINCT FROM gold.trade_count
   OR silver.volume IS DISTINCT FROM gold.volume

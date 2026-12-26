-- What gold contains. Runs on its own: paste it into `make lake-ui` to try a change.
SELECT
    currency_pair,
    date_trunc('minute', event_timestamp)                      AS minute,
    -- trade_id breaks ties, so a rerun always picks the same trade
    first(rate ORDER BY event_timestamp, trade_id)             AS open,
    max(rate)                                                  AS high,
    min(rate)                                                  AS low,
    last(rate ORDER BY event_timestamp, trade_id)              AS close,
    (sum(quote_amount) / sum(base_amount))::DECIMAL(18,8)      AS vwap,
    sum(base_amount)                                           AS volume,
    sum(quote_amount)                                          AS quote_volume,
    count(*)                                                   AS trade_count,
    now()                                                      AS refreshed_at
FROM (
    -- widen rate first: DECIMAL(18,8) * DECIMAL(18,8) overflows even for ordinary trades
    SELECT *, rate::DECIMAL(38,8) * base_amount AS quote_amount
    FROM lake.silver_fx_trade
)
GROUP BY currency_pair, minute

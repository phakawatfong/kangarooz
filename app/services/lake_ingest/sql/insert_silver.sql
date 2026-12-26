-- Add only the trades silver doesn't have yet (duplicates are identical copies, so there is nothing to update).
-- Not MERGE INTO: in DuckDB 1.5.6 a MERGE that inserts writes a Parquet file every time, bypassing inlining.
-- ponytail: the NOT EXISTS scans all of silver per batch; add an event_timestamp bound when it gets slow.
INSERT INTO lake.silver_fx_trade
SELECT
    trade_id, user_id, currency_pair, side, rate, base_amount, event_timestamp,
    now() AS etl_loaded_at
FROM (
    -- the same trade can appear twice within one batch: keep the first
    SELECT DISTINCT ON (trade_id) *
    FROM incoming
    ORDER BY trade_id, kafka_partition, kafka_offset
) AS candidate
WHERE NOT EXISTS (
    SELECT 1 FROM lake.silver_fx_trade AS existing WHERE existing.trade_id = candidate.trade_id
)

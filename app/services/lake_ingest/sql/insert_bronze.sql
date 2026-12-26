-- Append the whole micro-batch. `incoming` is the decoded batch; ? is the batch id.
INSERT INTO lake.bronze_fx_trade BY NAME
SELECT *, now() AS etl_loaded_at, ?::BIGINT AS batch_id
FROM incoming

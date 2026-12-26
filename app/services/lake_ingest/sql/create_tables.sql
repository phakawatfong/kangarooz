-- The lake's tables. DuckLake has no PRIMARY KEY / UNIQUE, so uniqueness comes from how ingest writes.
-- Other services read silver: treat its columns as a contract with them.

-- Bronze: every message exactly as it landed, duplicates included, plus where it came from.
CREATE TABLE IF NOT EXISTS lake.bronze_fx_trade (
    trade_id        VARCHAR       NOT NULL,
    user_id         VARCHAR       NOT NULL,
    currency_pair   VARCHAR       NOT NULL,
    side            VARCHAR       NOT NULL,
    rate            DECIMAL(18,8) NOT NULL,
    base_amount     DECIMAL(18,8) NOT NULL,
    event_timestamp TIMESTAMPTZ   NOT NULL,
    kafka_partition INTEGER       NOT NULL,
    kafka_offset    BIGINT        NOT NULL,
    kafka_timestamp TIMESTAMPTZ   NOT NULL,
    etl_loaded_at   TIMESTAMPTZ   NOT NULL,
    batch_id        BIGINT        NOT NULL
);

-- Silver: one row per trade_id, late trades included. Analysts and gold read this one.
CREATE TABLE IF NOT EXISTS lake.silver_fx_trade (
    trade_id        VARCHAR       NOT NULL,
    user_id         VARCHAR       NOT NULL,
    currency_pair   VARCHAR       NOT NULL,
    side            VARCHAR       NOT NULL,
    rate            DECIMAL(18,8) NOT NULL,
    base_amount     DECIMAL(18,8) NOT NULL,
    event_timestamp TIMESTAMPTZ   NOT NULL,
    etl_loaded_at   TIMESTAMPTZ   NOT NULL
);

-- Ledger: which batches have landed, so a replayed batch is skipped.
CREATE TABLE IF NOT EXISTS lake.ingest_batch (
    batch_id     BIGINT      NOT NULL,
    bronze_rows  BIGINT      NOT NULL,
    committed_at TIMESTAMPTZ NOT NULL
);

ALTER TABLE lake.bronze_fx_trade SET PARTITIONED BY (year(etl_loaded_at), month(etl_loaded_at), day(etl_loaded_at));
ALTER TABLE lake.silver_fx_trade SET PARTITIONED BY (year(event_timestamp), month(event_timestamp), day(event_timestamp));

-- Gold: one row per currency pair per minute (UTC). Dashboards read this table.
CREATE TABLE IF NOT EXISTS lake.gold_pair_minute (
    currency_pair VARCHAR        NOT NULL,
    minute        TIMESTAMPTZ    NOT NULL,
    open          DECIMAL(18,8)  NOT NULL,
    high          DECIMAL(18,8)  NOT NULL,
    low           DECIMAL(18,8)  NOT NULL,
    close         DECIMAL(18,8)  NOT NULL,
    vwap          DECIMAL(18,8)  NOT NULL,  -- for longer periods use sum(quote_volume) / sum(volume), never avg(vwap)
    volume        DECIMAL(38,8)  NOT NULL,  -- in the pair's base currency, so don't add it up across pairs
    quote_volume  DECIMAL(38,16) NOT NULL,  -- in the pair's quote currency
    trade_count   BIGINT         NOT NULL,
    refreshed_at  TIMESTAMPTZ    NOT NULL   -- when the job ran, not how recent the trades are
);

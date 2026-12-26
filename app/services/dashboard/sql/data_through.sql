-- The latest minute that has trades. If this falls behind while refreshed_at moves, ingest or the producer stopped.
SELECT strftime(max(minute), '%d %b %H:%M UTC')
       || ' (' || date_diff('minute', max(minute), now()) || ' min ago)' AS data_through
FROM gold_pair_minute

-- Last hour of data for one pair. The pair comes from the dashboard's filter.
SELECT minute, close, vwap
FROM gold_pair_minute
WHERE currency_pair = {{pair}}
  AND minute > (SELECT max(minute) FROM gold_pair_minute) - INTERVAL 1 HOUR
ORDER BY minute

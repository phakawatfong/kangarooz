-- Same hour as price.sql. Volume is in the pair's base currency, so it is only shown per pair.
SELECT minute, volume
FROM gold_pair_minute
WHERE currency_pair = {{pair}}
  AND minute > (SELECT max(minute) FROM gold_pair_minute) - INTERVAL 1 HOUR
ORDER BY minute

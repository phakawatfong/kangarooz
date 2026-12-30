-- Each user's usual share of all trades: the median over 10-second windows, the detector's window length.
-- The median ignores a short burst, so an attack is not learned as normal.
-- To try it in `make lake-ui`, replace $history_start and $history_end with timestamps.
WITH trades AS (
    SELECT user_id, time_bucket(INTERVAL 10 SECOND, event_timestamp) AS window_start
    FROM lake.silver_fx_trade
    WHERE event_timestamp >= $history_start AND event_timestamp < $history_end
), market AS (
    SELECT window_start, count(*) AS market_trades
    FROM trades
    GROUP BY window_start
), per_user AS (
    SELECT user_id, window_start, count(*) AS user_trades
    FROM trades
    GROUP BY user_id, window_start
)
SELECT
    user_id,
    -- windows in which the user did not trade count as 0
    median(coalesce(user_trades, 0) / market_trades) AS share,
    count(*)                                         AS windows
FROM (SELECT DISTINCT user_id FROM trades)
CROSS JOIN market
LEFT JOIN per_user USING (user_id, window_start)
GROUP BY user_id
HAVING share > 0
ORDER BY user_id

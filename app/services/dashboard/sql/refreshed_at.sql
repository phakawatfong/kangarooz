-- When the gold job last ran. Says nothing about how recent the trades are: see data_through.sql.
SELECT strftime(max(refreshed_at), '%d %b %H:%M:%S UTC')
       || ' (' || date_diff('second', max(refreshed_at), now()) || ' s ago)' AS gold_refreshed_at
FROM gold_pair_minute

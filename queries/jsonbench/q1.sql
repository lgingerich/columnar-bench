-- Q1 (Official JSONBench): Count events by collection type, ordered descending
SELECT
    json_get_str(data, 'commit', 'collection') AS event,
    COUNT(*) AS count
FROM bluesky
GROUP BY event
ORDER BY count DESC;

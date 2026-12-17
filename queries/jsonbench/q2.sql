-- Q2 (Official JSONBench): Count create operations and distinct users by collection type
SELECT
    json_get_str(data, 'commit', 'collection') AS event,
    COUNT(*) AS count,
    COUNT(DISTINCT json_get_str(data, 'did')) AS users
FROM bluesky
WHERE json_get_str(data, 'kind') = 'commit'
  AND json_get_str(data, 'commit', 'operation') = 'create'
GROUP BY event
ORDER BY count DESC;

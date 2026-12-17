-- Q9: Delete operation breakdown by collection (selective substring filter + JSON path grouping)
SELECT
    json_get_str(data, 'commit', 'collection') AS event,
    COUNT(*) AS delete_count,
    COUNT(DISTINCT json_get_str(data, 'did')) AS unique_users
FROM bluesky
WHERE data LIKE '%"operation":"delete"%'
GROUP BY event
ORDER BY delete_count DESC;

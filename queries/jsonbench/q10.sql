-- Q10: Top 10 most-replied root posts (substring pre-filter + deep 5-level JSON path extraction)
SELECT
    json_get_str(data, 'commit', 'record', 'reply', 'root', 'uri') AS root_uri,
    COUNT(*) AS reply_count
FROM bluesky
WHERE data LIKE '%"reply":{%'
GROUP BY root_uri
ORDER BY reply_count DESC
LIMIT 10;

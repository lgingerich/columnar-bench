-- Q5 (Official JSONBench): Top 3 users with longest activity span between first and last post (ms)
SELECT
    json_get_str(data, 'did') AS user_id,
    (MAX(json_get_int(data, 'time_us')) - MIN(json_get_int(data, 'time_us'))) / 1000 AS activity_span
FROM bluesky
WHERE json_get_str(data, 'kind') = 'commit'
  AND json_get_str(data, 'commit', 'operation') = 'create'
  AND json_get_str(data, 'commit', 'collection') = 'app.bsky.feed.post'
GROUP BY user_id
ORDER BY activity_span DESC
LIMIT 3;

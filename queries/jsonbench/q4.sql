-- Q4 (Official JSONBench): Top 3 users who made their first post earliest
SELECT
    json_get_str(data, 'did') AS user_id,
    to_timestamp_micros(MIN(json_get_int(data, 'time_us'))) AS first_post_ts
FROM bluesky
WHERE json_get_str(data, 'kind') = 'commit'
  AND json_get_str(data, 'commit', 'operation') = 'create'
  AND json_get_str(data, 'commit', 'collection') = 'app.bsky.feed.post'
GROUP BY user_id
ORDER BY first_post_ts ASC
LIMIT 3;

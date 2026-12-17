-- Q3 (Official JSONBench): Aggregate post, repost, and like events by hour of day
SELECT
    json_get_str(data, 'commit', 'collection') AS event,
    EXTRACT(HOUR FROM to_timestamp_micros(json_get_int(data, 'time_us'))) AS hour_of_day,
    COUNT(*) AS count
FROM bluesky
WHERE json_get_str(data, 'kind') = 'commit'
  AND json_get_str(data, 'commit', 'operation') = 'create'
  AND json_get_str(data, 'commit', 'collection') IN ('app.bsky.feed.post', 'app.bsky.feed.repost', 'app.bsky.feed.like')
GROUP BY event, hour_of_day
ORDER BY hour_of_day, event;

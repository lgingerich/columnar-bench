-- Q7: Top 10 Japanese-language posters (selective substring filter + random-access JSON decode)
SELECT
    json_get_str(data, 'did') AS user_id,
    COUNT(*) AS post_count,
    MIN(json_get_str(data, 'commit', 'record', 'createdAt')) AS first_created_at
FROM bluesky
WHERE data LIKE '%"collection":"app.bsky.feed.post"%'
  AND data LIKE '%"langs":["ja"]%'
GROUP BY user_id
ORDER BY post_count DESC
LIMIT 10;

-- Q8: High-selectivity hashtag search extracting author and post text (point random-access decode)
SELECT
    json_get_str(data, 'did') AS user_id,
    json_get_str(data, 'commit', 'record', 'text') AS post_text
FROM bluesky
WHERE data LIKE '%"collection":"app.bsky.feed.post"%'
  AND (data LIKE '%#art%' OR data LIKE '%#photography%')
ORDER BY user_id
LIMIT 25;

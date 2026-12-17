-- Q6: Count posts containing external HTTPS links (substring predicate pushdown)
SELECT COUNT(*) AS link_posts
FROM bluesky
WHERE data LIKE '%"collection":"app.bsky.feed.post"%'
  AND data LIKE '%https://%';

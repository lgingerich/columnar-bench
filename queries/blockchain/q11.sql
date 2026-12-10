-- Q11: Top 25 event signatures (topic0) by log volume, distinct emitters, and avg payload size
SELECT
    topic0,
    COUNT(*) AS log_count,
    COUNT(DISTINCT address) AS emitter_contracts,
    AVG(CAST(LENGTH(data) AS DOUBLE)) AS avg_data_len
FROM logs
WHERE topic0 IS NOT NULL
GROUP BY topic0
ORDER BY log_count DESC
LIMIT 25;

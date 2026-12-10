-- Q12: Top 20 4-byte function selectors extracted from transaction calldata
SELECT
    SUBSTR(input, 1, 10) AS selector,
    COUNT(*) AS call_count,
    SUM(CAST(receipt_gas_used AS BIGINT)) AS total_gas_used,
    AVG(CAST(LENGTH(input) AS DOUBLE)) AS avg_input_len
FROM transactions
WHERE LENGTH(input) >= 10
GROUP BY 1
ORDER BY call_count DESC
LIMIT 20;

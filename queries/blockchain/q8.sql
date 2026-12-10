-- Q8: Top 25 gas-consuming contracts with distinct callers and revert rate
SELECT
    to_address,
    COUNT(*) AS tx_count,
    COUNT(DISTINCT from_address) AS unique_callers,
    SUM(CAST(receipt_gas_used AS BIGINT)) AS total_gas_used,
    SUM(CASE WHEN NOT receipt_status THEN 1 ELSE 0 END) AS reverted_txs
FROM transactions
WHERE to_address IS NOT NULL
GROUP BY to_address
ORDER BY total_gas_used DESC
LIMIT 25;

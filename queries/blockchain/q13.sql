-- Q13: Calldata substring scan for transactions referencing USDC address in input payload
SELECT
    to_address,
    COUNT(*) AS tx_count,
    SUM(CAST(receipt_gas_used AS BIGINT)) AS total_gas_used
FROM transactions
WHERE input LIKE '%a0b86991c6218b36c1d19d4a2e9eb0ce3606eb48%'
  AND to_address IS NOT NULL
GROUP BY to_address
ORDER BY tx_count DESC
LIMIT 20;

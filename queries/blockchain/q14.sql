-- Q14: Reverted transactions grouped by target contract and 4-byte function selector
SELECT
    to_address,
    SUBSTR(input, 1, 10) AS selector,
    COUNT(*) AS revert_count,
    SUM(CAST(receipt_gas_used AS BIGINT)) AS wasted_gas,
    SUM(CAST(receipt_gas_used AS DOUBLE) * CAST(receipt_effective_gas_price AS DOUBLE)) / 1e18 AS wasted_eth
FROM transactions
WHERE receipt_status = false
  AND to_address IS NOT NULL
GROUP BY 1, 2
ORDER BY wasted_gas DESC
LIMIT 25;

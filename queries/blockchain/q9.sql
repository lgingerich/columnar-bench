-- Q9: Top 25 most active transaction senders (traders/bots) by count and total ETH fees
SELECT
    from_address,
    COUNT(*) AS tx_count,
    SUM(CAST(receipt_gas_used AS BIGINT)) AS total_gas_used,
    SUM(CAST(receipt_gas_used AS DOUBLE) * CAST(receipt_effective_gas_price AS DOUBLE)) / 1e18 AS total_fees_eth
FROM transactions
GROUP BY from_address
ORDER BY tx_count DESC
LIMIT 25;

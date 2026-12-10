-- Q2: Hourly transaction volume, revert rate, and ETH fees paid (transactions)
SELECT
    DATE_TRUNC('hour', block_timestamp) AS hour,
    COUNT(*) AS tx_count,
    SUM(CASE WHEN NOT receipt_status THEN 1 ELSE 0 END) AS reverted_txs,
    COUNT(DISTINCT from_address) AS unique_senders,
    SUM(CAST(receipt_gas_used AS BIGINT)) AS total_gas_used,
    SUM(CAST(receipt_gas_used AS DOUBLE) * CAST(receipt_effective_gas_price AS DOUBLE)) / 1e18 AS total_fees_eth
FROM transactions
GROUP BY 1
ORDER BY 1;

-- Q1: Hourly network activity & gas utilization rollup (blocks)
SELECT
    DATE_TRUNC('hour', timestamp) AS hour,
    COUNT(*) AS block_count,
    SUM(CAST(transaction_count AS BIGINT)) AS total_txs,
    SUM(CAST(gas_used AS DOUBLE)) / NULLIF(SUM(CAST(gas_limit AS DOUBLE)), 0) AS gas_utilization,
    AVG(CAST(base_fee_per_gas AS DOUBLE)) / 1e9 AS avg_base_fee_gwei,
    MAX(CAST(base_fee_per_gas AS DOUBLE)) / 1e9 AS max_base_fee_gwei,
    SUM(COALESCE(CAST(blob_gas_used AS BIGINT), 0)) AS total_blob_gas
FROM blocks
GROUP BY 1
ORDER BY 1;

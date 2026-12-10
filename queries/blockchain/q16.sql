-- Q16: Block builder / miner priority fee & throughput analysis (blocks JOIN transactions)
SELECT
    b.miner,
    COUNT(DISTINCT b.hash) AS blocks_built,
    COUNT(*) AS total_txs,
    SUM(CAST(t.receipt_gas_used AS BIGINT)) AS total_gas_used,
    SUM(
        (CAST(t.receipt_effective_gas_price AS DOUBLE) - COALESCE(CAST(b.base_fee_per_gas AS DOUBLE), 0))
        * CAST(t.receipt_gas_used AS DOUBLE)
    ) / 1e18 AS total_priority_fees_eth
FROM blocks b
JOIN transactions t
    ON b.hash = t.block_hash
GROUP BY b.miner
ORDER BY blocks_built DESC
LIMIT 20;

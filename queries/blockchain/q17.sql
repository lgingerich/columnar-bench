-- Q17: Three-way join — contract deployments and their emitted deployment logs by builder
WITH tx_log_counts AS (
    SELECT
        block_hash,
        transaction_hash,
        COUNT(log_index) AS tx_logs
    FROM logs
    GROUP BY block_hash, transaction_hash
)
SELECT
    b.miner,
    COUNT(*) AS deployed_contracts,
    SUM(COALESCE(l.tx_logs, 0)) AS deployment_logs,
    SUM(CAST(t.receipt_gas_used AS BIGINT)) AS deploy_gas_used
FROM blocks b
JOIN transactions t
    ON b.hash = t.block_hash
LEFT JOIN tx_log_counts l
    ON t.block_hash = l.block_hash
   AND t.hash = l.transaction_hash
WHERE t.to_address IS NULL
  AND t.receipt_contract_address IS NOT NULL
GROUP BY b.miner
ORDER BY deployed_contracts DESC
LIMIT 20;

-- Q18: Multi-hop / complex DeFi transactions (>= 20 logs) joined with ERC-20 transfers
SELECT
    t.block_number,
    t.hash,
    t.from_address,
    t.to_address,
    CAST(t.log_count AS BIGINT) AS total_logs,
    COUNT(*) AS erc20_transfers,
    COUNT(DISTINCT l.address) AS distinct_tokens,
    CAST(t.receipt_gas_used AS BIGINT) AS gas_used
FROM transactions t
JOIN logs l
    ON t.block_hash = l.block_hash
   AND t.hash = l.transaction_hash
WHERE t.log_count >= 20
  AND l.topic0 = '0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef'
GROUP BY 1, 2, 3, 4, 5, 8
ORDER BY erc20_transfers DESC
LIMIT 50;

-- Q15: DEX swap attribution (logs JOIN transactions) — top routers and distinct traders
SELECT
    t.to_address AS router,
    COUNT(*) AS swap_events,
    COUNT(DISTINCT t.hash) AS swap_txs,
    COUNT(DISTINCT t.from_address) AS unique_traders,
    SUM(CAST(t.receipt_gas_used AS BIGINT)) AS total_gas_used
FROM logs l
JOIN transactions t
    ON l.block_hash = t.block_hash
   AND l.transaction_hash = t.hash
WHERE l.topic0 IN (
    '0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67', -- Uniswap V3 Swap
    '0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f'  -- Uniswap V4 Swap
)
  AND t.to_address IS NOT NULL
GROUP BY t.to_address
ORDER BY swap_events DESC
LIMIT 25;

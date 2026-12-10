-- Q3: Hourly DEX swap counts and active pools across Uniswap V2, V3, and V4 (logs)
SELECT
    DATE_TRUNC('hour', block_timestamp) AS hour,
    topic0,
    COUNT(*) AS swap_count,
    COUNT(DISTINCT address) AS active_pools
FROM logs
WHERE topic0 IN (
    '0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822', -- Uniswap V2 Swap
    '0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67', -- Uniswap V3 Swap
    '0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f'  -- Uniswap V4 Swap
)
GROUP BY 1, 2
ORDER BY 1, 2;

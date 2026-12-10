-- Q6: Single contract event tape over a 2,000-block window (Uniswap V4 PoolManager Swaps)
SELECT
    block_number,
    block_timestamp,
    transaction_hash,
    log_index,
    topic1,
    topic2,
    data
FROM logs
WHERE address = '0x000000000004444c5dc75cb358380d2e3de08a90'
  AND topic0 = '0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f'
  AND block_number BETWEEN 26585000 AND 26587000
ORDER BY block_number, log_index;

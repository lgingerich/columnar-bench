-- Q7: Selective indexed topic scan (ERC-20 transfers involving Uniswap V4 PoolManager)
SELECT
    block_number,
    log_index,
    transaction_hash,
    address AS token_address,
    topic1 AS from_topic,
    topic2 AS to_topic,
    data
FROM logs
WHERE topic0 = '0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef'
  AND (
      topic1 = '0x000000000000000000000000000000000004444c5dc75cb358380d2e3de08a90'
      OR topic2 = '0x000000000000000000000000000000000004444c5dc75cb358380d2e3de08a90'
  )
ORDER BY block_number DESC, log_index DESC
LIMIT 100;

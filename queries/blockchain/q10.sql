-- Q10: Top 25 ERC-20 tokens by transfer count and unique senders/receivers
SELECT
    address AS token_address,
    COUNT(*) AS transfer_count,
    COUNT(DISTINCT topic1) AS unique_senders,
    COUNT(DISTINCT topic2) AS unique_receivers
FROM logs
WHERE topic0 = '0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef'
GROUP BY address
ORDER BY transfer_count DESC
LIMIT 25;

-- Q19: Latest Uniswap V3 Swap per pool using ROW_NUMBER() window function
SELECT
    address AS pool,
    block_number,
    log_index,
    transaction_hash,
    LENGTH(data) AS data_len
FROM (
    SELECT
        address,
        block_number,
        log_index,
        transaction_hash,
        data,
        ROW_NUMBER() OVER (
            PARTITION BY address
            ORDER BY block_number DESC, log_index DESC
        ) AS rn
    FROM logs
    WHERE topic0 = '0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67'
) ranked
WHERE rn = 1
ORDER BY block_number DESC, log_index DESC
LIMIT 50;

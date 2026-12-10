-- Q4: Point lookup of a single complex transaction joined with all its emitted logs
SELECT
    t.block_number,
    t.hash,
    t.from_address,
    t.to_address,
    t.receipt_gas_used,
    l.log_index,
    l.address AS emitter,
    l.topic0,
    LENGTH(l.data) AS data_len
FROM transactions t
JOIN logs l
    ON t.block_hash = l.block_hash
   AND t.hash = l.transaction_hash
WHERE t.hash = '0xbc164a4fa89839b000bb7ce440f38682d8cfaf58af360cfc6601a467a36c88cc'
ORDER BY l.log_index;

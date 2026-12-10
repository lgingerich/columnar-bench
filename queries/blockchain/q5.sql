-- Q5: Wallet / trader recent transaction history lookup (from or to address)
SELECT
    block_number,
    block_timestamp,
    transaction_index,
    hash,
    from_address,
    to_address,
    value,
    receipt_gas_used,
    receipt_status
FROM transactions
WHERE from_address = '0x6872b6630a3afcd3117191a8403c2002e13df7de'
   OR to_address = '0x6872b6630a3afcd3117191a8403c2002e13df7de'
ORDER BY block_number DESC, transaction_index DESC
LIMIT 100;

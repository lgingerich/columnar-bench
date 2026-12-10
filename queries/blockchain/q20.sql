-- Q20: Rolling 50-block base fee moving average and largest block-over-block gas spikes
WITH fee_stats AS (
    SELECT
        number,
        timestamp,
        CAST(base_fee_per_gas AS DOUBLE) / 1e9 AS base_fee_gwei,
        LAG(CAST(base_fee_per_gas AS DOUBLE) / 1e9) OVER (ORDER BY number) AS prev_base_fee_gwei,
        AVG(CAST(base_fee_per_gas AS DOUBLE) / 1e9) OVER (
            ORDER BY number
            ROWS BETWEEN 49 PRECEDING AND CURRENT ROW
        ) AS ma50_base_fee_gwei,
        CAST(gas_used AS DOUBLE) / NULLIF(CAST(gas_limit AS DOUBLE), 0) AS gas_util
    FROM blocks
    WHERE base_fee_per_gas IS NOT NULL
)
SELECT
    number,
    timestamp,
    base_fee_gwei,
    prev_base_fee_gwei,
    ma50_base_fee_gwei,
    base_fee_gwei - prev_base_fee_gwei AS delta_gwei,
    gas_util
FROM fee_stats
WHERE prev_base_fee_gwei IS NOT NULL
ORDER BY delta_gwei DESC
LIMIT 50;

UPDATE s_trading_signal
SET status = %s,
    updated_at = %s
WHERE id = %s

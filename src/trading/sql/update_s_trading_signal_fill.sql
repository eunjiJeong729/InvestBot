UPDATE s_trading_signal
SET status = %s,
    filled_qty = %s,
    filled_price = %s,
    filled_at = %s,
    updated_at = %s
WHERE id = %s

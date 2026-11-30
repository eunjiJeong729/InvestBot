INSERT INTO s_trading_signal
(
    account_no, asset_type, asset_code, signal_type, signal_reason, order_type,
    quantity, status, order_price, filled_price, filled_qty, order_no,
    orig_order_no, band_history_id, created_at, submitted_at, filled_at, updated_at
)
VALUES
(
    %s, %s, %s, %s, %s, %s,
    %s, %s, %s, %s, %s, %s,
    %s, %s, %s, %s, %s, %s
)

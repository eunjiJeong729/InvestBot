INSERT INTO f_trading_asset_band_history
(
    asset_type, asset_code, band_q1, band_q2, band_q3,
    start_market_time, end_market_time, execution_state, created_at
)
VALUES
(
    %s, %s, %s, %s, %s,
    %s, %s, %s, %s
)

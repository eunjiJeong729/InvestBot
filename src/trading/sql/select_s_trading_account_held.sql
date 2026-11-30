SELECT asset_type, asset_code, own_quantity, trde_able_qty
FROM s_trading_account
WHERE account_no = %s
  AND asset_type != %s

CREATE OR REPLACE VIEW `darkstore-monitor.darkstore_core.v_stockout_risk` AS
SELECT
  store_id,
  product_id,
  category,
  stock_qty,
  reorder_level,
  CASE
    WHEN stock_qty = 0 THEN 'OUT_OF_STOCK'
    WHEN stock_qty <= reorder_level / 2 THEN 'CRITICAL'
    ELSE 'LOW'
  END AS risk_level,
  GREATEST(reorder_level * 2 - stock_qty, 0) AS suggested_reorder_qty,
  snapshot_ts
FROM `darkstore-monitor.darkstore_core.curr_inventory`
WHERE stock_qty <= reorder_level
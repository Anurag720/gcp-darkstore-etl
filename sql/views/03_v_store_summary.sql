CREATE OR REPLACE VIEW `darkstore-monitor.darkstore_core.v_store_summary` AS
SELECT
  store_id,
  COUNT(*) AS products_tracked,
  COUNTIF(stock_qty = 0) AS out_of_stock,
  COUNTIF(stock_qty > 0 AND stock_qty <= reorder_level) AS low_stock,
  COUNTIF(
    expiry_date IS NOT NULL AND stock_qty > 0
    AND expiry_date <= DATE_ADD(CURRENT_DATE('Asia/Kolkata'), INTERVAL 2 DAY)
  ) AS expiring_soon,
  ROUND(100 * COUNTIF(stock_qty <= reorder_level) / COUNT(*), 1) AS pct_at_risk,
  MAX(snapshot_ts) AS last_snapshot_ts
FROM `darkstore-monitor.darkstore_core.curr_inventory`
GROUP BY store_id
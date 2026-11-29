CREATE OR REPLACE VIEW `darkstore-monitor.darkstore_core.v_expiry_risk` AS
SELECT
  store_id,
  product_id,
  category,
  stock_qty,
  expiry_date,
  DATE_DIFF(expiry_date, CURRENT_DATE('Asia/Kolkata'), DAY) AS days_to_expiry,
  CASE
    WHEN expiry_date < CURRENT_DATE('Asia/Kolkata') THEN 'EXPIRED'
    WHEN expiry_date = CURRENT_DATE('Asia/Kolkata') THEN 'EXPIRES_TODAY'
    ELSE 'EXPIRES_SOON'
  END AS expiry_status,
  snapshot_ts
FROM `darkstore-monitor.darkstore_core.curr_inventory`
WHERE expiry_date IS NOT NULL
  AND stock_qty > 0
  AND expiry_date <= DATE_ADD(CURRENT_DATE('Asia/Kolkata'), INTERVAL 2 DAY)
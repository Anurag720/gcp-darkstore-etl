CREATE TABLE IF NOT EXISTS `darkstore-monitor.darkstore_stg.stg_inventory` (
  store_id       STRING,
  product_id     STRING,
  category       STRING,
  stock_qty      STRING,
  reorder_level  STRING,
  expiry_date    STRING,
  snapshot_ts    STRING,
  run_id         STRING,
  file_name      STRING,
  load_ts        TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);
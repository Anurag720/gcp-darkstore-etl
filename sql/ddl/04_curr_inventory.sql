CREATE TABLE IF NOT EXISTS `darkstore-monitor.darkstore_core.curr_inventory` (
  store_id       STRING NOT NULL,
  product_id     STRING NOT NULL,
  category       STRING,
  stock_qty      INT64,
  reorder_level  INT64,
  expiry_date    DATE,
  snapshot_ts    TIMESTAMP,
  last_run_id    STRING,
  updated_ts     TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
)
CLUSTER BY store_id, product_id;
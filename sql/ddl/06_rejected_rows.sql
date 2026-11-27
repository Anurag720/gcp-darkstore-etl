CREATE TABLE IF NOT EXISTS `darkstore-monitor.darkstore_audit.rejected_rows` (
  run_id         STRING,
  file_name      STRING,
  row_number     INT64,
  raw_row        STRING,
  reject_reason  STRING,
  created_ts     TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);
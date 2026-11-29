CREATE TABLE IF NOT EXISTS `darkstore-monitor.darkstore_audit.audit_alerts` (
  alert_ts    TIMESTAMP DEFAULT CURRENT_TIMESTAMP(),
  alert_type  STRING,
  ref_key     STRING,
  file_name   STRING,
  details     STRING
);
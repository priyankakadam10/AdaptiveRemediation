# Databricks notebook source
# MAGIC %md
# MAGIC # One-time setup: catalog, schemas, volume, tables
# MAGIC Run this **once** before `databricks bundle deploy` (the file-arrival trigger needs the volume to exist).
# MAGIC
# MAGIC | Schema | Purpose |
# MAGIC |---|---|
# MAGIC | `bronze` | raw landed data (`<entity>_raw`), `ingestion_log`, landing volume |
# MAGIC | `silver` | validated / remediated data (AUTO_FIX lane output) |
# MAGIC | `dq_ops` | audit log, review queue, rejected records, review decisions, learned synonyms, notifications |

# COMMAND ----------

import os, sys
HERE = os.getcwd()
sys.path.insert(0, os.path.abspath(os.path.join(HERE, "..")))
from remediation_core import load_configs, SPARK_TYPES

dbutils.widgets.text("catalog", "dq_platform")
dbutils.widgets.text("entity", "mifrs_tran")
catalog, entity = dbutils.widgets.get("catalog"), dbutils.widgets.get("entity")
cfg = load_configs(os.path.abspath(os.path.join(HERE, "..", "..", "configs")))

# COMMAND ----------

try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS `{catalog}`")
except Exception as e:      # no CREATE CATALOG privilege / no default storage -> use an existing catalog
    print("Could not create catalog, will try to use the existing one:", str(e)[:300])
spark.sql(f"USE CATALOG `{catalog}`")          # raises if the catalog really does not exist

for s, c in [("bronze", "raw landed data"), ("silver", "validated and remediated data"),
             ("dq_ops", "audit, review, reject and notification tables")]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog}`.`{s}` COMMENT '{c}'")

spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`bronze`.`landing`")
dbutils.fs.mkdirs(f"/Volumes/{catalog}/bronze/landing/{entity}")
print("Drop files into:", f"/Volumes/{catalog}/bronze/landing/{entity}/")

# COMMAND ----------

T = lambda schema, name: f"`{catalog}`.`{schema}`.`{name}`"

# silver columns are generated from configs/canonical_schema.json so they can never drift
silver_cols = ", ".join(f"`{c}` {SPARK_TYPES.get(r['datatype'], 'string')}" for c, r in cfg["canonical_schema"].items())

CM = "TBLPROPERTIES ('delta.columnMapping.mode' = 'name', 'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5')"
ddl = [
 # ---------------- bronze ----------------
 f"CREATE TABLE IF NOT EXISTS {T('bronze', entity + '_raw')} (_source_file STRING, _ingested_at TIMESTAMP, _batch_id STRING) {CM}",
 f"CREATE TABLE IF NOT EXISTS {T('bronze', 'ingestion_log')} (source_file STRING, entity STRING, batch_id STRING, columns ARRAY<STRING>, row_count BIGINT, ingested_at TIMESTAMP)",
 # ---------------- silver ----------------
 f"CREATE TABLE IF NOT EXISTS {T('silver', entity)} ({silver_cols}, _source_file STRING, _run_id STRING, _processed_at TIMESTAMP) {CM}",
 # ---------------- dq_ops ----------------
 f"CREATE TABLE IF NOT EXISTS {T('dq_ops', 'audit_log')} (run_id STRING, entity STRING, ts TIMESTAMP, issue_type STRING, column_name STRING, action STRING, risk_score DOUBLE, confidence DOUBLE, rows_affected BIGINT, details STRING, source_file STRING)",
 f"CREATE TABLE IF NOT EXISTS {T('dq_ops', 'review_queue')} (review_id STRING, run_id STRING, entity STRING, source_file STRING, issue_type STRING, scope STRING, column_name STRING, source_column STRING, target_column STRING, record_json STRING, confidence DOUBLE, risk_score DOUBLE, action STRING, details STRING, status STRING, created_at TIMESTAMP, resolved_at TIMESTAMP, resolved_by STRING, resolution STRING)",
 f"CREATE TABLE IF NOT EXISTS {T('dq_ops', 'rejected_records')} (run_id STRING, entity STRING, source_file STRING, issue_type STRING, scope STRING, column_name STRING, record_json STRING, risk_score DOUBLE, details STRING, rejected_at TIMESTAMP, reason STRING)",
 f"CREATE TABLE IF NOT EXISTS {T('dq_ops', 'review_decisions')} (review_id STRING, decision STRING, corrected_value STRING, reviewed_by STRING, reviewed_at TIMESTAMP)",
 f"CREATE TABLE IF NOT EXISTS {T('dq_ops', 'learned_synonyms')} (canonical_column STRING, alias STRING, approved_by STRING, approved_at TIMESTAMP, source_review_id STRING)",
 f"CREATE TABLE IF NOT EXISTS {T('dq_ops', 'processed_files')} (source_file STRING, entity STRING, run_id STRING, status STRING, rows_in BIGINT, rows_silver BIGINT, processed_at TIMESTAMP)",
 f"CREATE TABLE IF NOT EXISTS {T('dq_ops', 'notifications')} (run_id STRING, channel STRING, recipient STRING, subject STRING, body STRING, status STRING, created_at TIMESTAMP)",
]
for stmt in ddl:
    spark.sql(stmt)
display(spark.sql(f"SHOW TABLES IN `{catalog}`.`dq_ops`"))

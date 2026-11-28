# Databricks notebook source
# MAGIC %md
# MAGIC # Task 2 – Remediate (risk engine + lanes)
# MAGIC For every bronze file not yet processed (or flagged `REPROCESS`):
# MAGIC schema matching → risk scoring → **three lanes**
# MAGIC
# MAGIC | Lane | Where it goes |
# MAGIC |---|---|
# MAGIC | AUTO_FIX | corrected automatically → `silver.<entity>`, logged in `dq_ops.audit_log` |
# MAGIC | REVIEW | held → `dq_ops.review_queue` (status `PENDING`) |
# MAGIC | REJECT | `dq_ops.rejected_records` |

# COMMAND ----------

# MAGIC %pip install rapidfuzz sentence-transformers scikit-learn

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import os, sys, uuid
HERE = os.getcwd()
sys.path.insert(0, os.path.abspath(os.path.join(HERE, "..")))
CONFIG_DIR = os.path.abspath(os.path.join(HERE, "..", "..", "configs"))
from pyspark.sql import functions as F
from remediation_core import load_configs, run_remediation, ValidationError

dbutils.widgets.text("catalog", "dq_platform")
dbutils.widgets.text("entity", "mifrs_tran")
dbutils.widgets.dropdown("hold_review_rows", "true", ["true", "false"])
dbutils.widgets.dropdown("use_semantic", "true", ["true", "false"])
dbutils.widgets.text("model_path", "all-MiniLM-L6-v2")
catalog, entity = dbutils.widgets.get("catalog"), dbutils.widgets.get("entity")
hold = dbutils.widgets.get("hold_review_rows") == "true"
use_semantic = dbutils.widgets.get("use_semantic") == "true"
model_path = dbutils.widgets.get("model_path")
T = lambda schema, name: f"`{catalog}`.`{schema}`.`{name}`"
run_id = str(uuid.uuid4())

AUDIT_COLS = ["run_id", "entity", "ts", "issue_type", "column_name", "action", "risk_score",
              "confidence", "rows_affected", "details", "source_file"]
REVIEW_COLS = ["review_id", "run_id", "entity", "source_file", "issue_type", "scope", "column_name",
               "source_column", "target_column", "record_json", "confidence", "risk_score", "action",
               "details", "status", "created_at", "resolved_at", "resolved_by", "resolution"]
REJECT_COLS = ["run_id", "entity", "source_file", "issue_type", "scope", "column_name", "record_json",
               "risk_score", "details", "rejected_at", "reason"]

# COMMAND ----------

# Config + aliases the reviewers approved earlier (verified-feedback adaptation)
cfg = load_configs(CONFIG_DIR)
for r in spark.table(T("dq_ops", "learned_synonyms")).collect():
    cfg["column_synonyms"].setdefault(r["canonical_column"], []).append(r["alias"])

log = spark.table(T("bronze", "ingestion_log")).filter(F.col("entity") == entity)
pf = spark.table(T("dq_ops", "processed_files")).filter(F.col("entity") == entity).select("source_file", "status")
pending = (log.join(pf, "source_file", "left")
              .filter(F.col("status").isNull() | (F.col("status") == "REPROCESS"))
              .select("source_file", "columns", "status").collect())
print(f"{len(pending)} file(s) to process")

# COMMAND ----------

for row in pending:
    path, cols, prev = row["source_file"], row["columns"], row["status"]
    print("\n=== Processing", path)
    if prev == "REPROCESS":      # old pending items for this file are replaced by the new run's items
        spark.sql(f"UPDATE {T('dq_ops','review_queue')} SET status='SUPERSEDED' "
                  f"WHERE source_file = '{path}' AND status = 'PENDING'")

    df = (spark.table(T("bronze", f"{entity}_raw")).filter(F.col("_source_file") == path)
               .select(*[F.col(f"`{c}`") for c in cols]))       # only the columns this file really had
    res, review_df = None, None
    try:
        res = run_remediation(spark, df, cfg, run_id, entity=entity, hold_review_rows=hold,
                              model_name_or_path=model_path, use_semantic=use_semantic)
        audit_df, review_df = res["audit_df"], res["review_df"]
    except ValidationError as e:
        audit_df = e.audit_df
        print("Post-repair validation FAILED:", e)

    # ---- file status ----
    if res is None:
        status = "FAILED_VALIDATION"
    elif res["halted"]:
        hard = review_df.filter("issue_type = 'MISSING_CRITICAL_COLUMN' AND action = 'REJECT'").limit(1).count() > 0
        status = "REJECTED_BATCH" if hard else "HALTED"
    else:
        status = "PROCESSED"

    # ---- audit (always) ----
    (audit_df.withColumn("source_file", F.lit(path)).select(*AUDIT_COLS)
             .write.mode("append").saveAsTable(T("dq_ops", "audit_log")))

    # ---- REVIEW lane ----
    if review_df is not None:
        rev = review_df.filter("action = 'REVIEW'")
        if rev.limit(1).count() > 0:
            (rev.withColumn("review_id", F.expr("uuid()")).withColumn("source_file", F.lit(path))
                .withColumn("status", F.lit("PENDING"))
                .withColumn("resolved_at", F.lit(None).cast("timestamp"))
                .withColumn("resolved_by", F.lit(None).cast("string"))
                .withColumn("resolution", F.lit(None).cast("string"))
                .select(*REVIEW_COLS).write.mode("append").saveAsTable(T("dq_ops", "review_queue")))
        # ---- REJECT lane ----
        rej = review_df.filter("action = 'REJECT'")
        if rej.limit(1).count() > 0:
            (rej.withColumn("source_file", F.lit(path)).withColumnRenamed("created_at", "rejected_at")
                .withColumn("reason", F.lit("RISK_REJECT")).select(*REJECT_COLS)
                .write.mode("append").saveAsTable(T("dq_ops", "rejected_records")))

    # ---- AUTO_FIX lane -> silver ----
    rows_silver = None
    if status == "PROCESSED":
        clean = (res["clean_df"].withColumn("_source_file", F.lit(path)).withColumn("_run_id", F.lit(run_id))
                                .withColumn("_processed_at", F.current_timestamp()))
        rows_silver = clean.count()
        clean.write.mode("append").option("mergeSchema", "true").saveAsTable(T("silver", entity))

    # ---- file bookkeeping ----
    (spark.createDataFrame([(path, entity, run_id, status, res["rows_in"] if res else None, rows_silver)],
        "source_file string, entity string, run_id string, status string, rows_in long, rows_silver long")
        .withColumn("processed_at", F.current_timestamp()).createOrReplaceTempView("_pf_upd"))
    spark.sql(f"MERGE INTO {T('dq_ops','processed_files')} t USING _pf_upd s ON t.source_file = s.source_file "
              f"WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
    print("Status:", status, "| rows to silver:", rows_silver)

# COMMAND ----------

try:
    dbutils.jobs.taskValues.set(key="run_id", value=run_id)     # picked up by the notify task
except Exception:
    pass
print("run_id:", run_id)

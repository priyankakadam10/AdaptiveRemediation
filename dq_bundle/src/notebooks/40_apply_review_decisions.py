# Databricks notebook source
# MAGIC %md
# MAGIC # Apply review decisions
# MAGIC Joins `dq_ops.review_queue` (PENDING) with `dq_ops.review_decisions` and:
# MAGIC * **ROW items** – `APPROVE` / `CORRECT` -> inserted into silver; `REJECT` -> `rejected_records`
# MAGIC * **COLUMN items** (schema mapping) – `APPROVE` / `CORRECT` -> alias saved in `learned_synonyms`
# MAGIC   (future files auto-fix) and the halted file is re-processed; `REJECT` -> file rejected
# MAGIC * resolved items get `status = RESOLVED`

# COMMAND ----------

import os, sys, uuid
HERE = os.getcwd()
sys.path.insert(0, os.path.abspath(os.path.join(HERE, "..")))
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from remediation_core import load_configs, AuditLog, SPARK_TYPES

dbutils.widgets.text("catalog", "dq_platform")
dbutils.widgets.text("entity", "mifrs_tran")
catalog, entity = dbutils.widgets.get("catalog"), dbutils.widgets.get("entity")
T = lambda schema, name: f"`{catalog}`.`{schema}`.`{name}`"
cfg = load_configs(os.path.abspath(os.path.join(HERE, "..", "..", "configs")))
canon = cfg["canonical_schema"]
run_id = str(uuid.uuid4())

# latest decision per review item, only for items still PENDING
w = Window.partitionBy("review_id").orderBy(F.col("reviewed_at").desc())
dec = (spark.table(T("dq_ops", "review_decisions")).withColumn("_rn", F.row_number().over(w))
            .filter("_rn = 1").drop("_rn")
            .withColumn("decision", F.upper(F.trim("decision")))
            .filter(F.col("decision").isin("APPROVE", "CORRECT", "REJECT")))
j = (spark.table(T("dq_ops", "review_queue")).filter((F.col("status") == "PENDING") & (F.col("entity") == entity))
          .join(dec, "review_id"))
n = j.count()
print("decisions to apply:", n)
try:
    dbutils.jobs.taskValues.set(key="run_id", value=run_id)
except Exception:
    pass
if n == 0:
    dbutils.notebook.exit("no decisions to apply")

audit = AuditLog(run_id, entity)

# COMMAND ----------

# ---------------- ROW-level items ----------------
rows = j.filter("scope = 'ROW'")
if rows.limit(1).count() > 0:
    ddl = ", ".join(f"`{c}` string" for c in canon)
    flat = rows.select("review_id", "decision", "column_name", "corrected_value", "source_file", "issue_type",
                       "record_json", "risk_score", "details", F.from_json("record_json", ddl).alias("r"))
    for c, rules in canon.items():
        t = SPARK_TYPES.get(rules["datatype"], "string")
        flat = flat.withColumn(c, F.col(f"r.`{c}`"))
        flat = flat.withColumn(c, F.when((F.col("decision") == "CORRECT") & (F.col("column_name") == c),
                                         F.col("corrected_value")).otherwise(F.col(c)))
        flat = flat.withColumn(c, F.expr(f"try_cast(`{c}` AS {t})"))

    ok = flat.filter(F.col("decision").isin("APPROVE", "CORRECT"))
    n_ok = ok.count()
    if n_ok:
        (ok.select(*list(canon), F.col("source_file").alias("_source_file"), F.lit(run_id).alias("_run_id"),
                   F.current_timestamp().alias("_processed_at"))
           .write.mode("append").option("mergeSchema", "true").saveAsTable(T("silver", entity)))
        audit.add("REVIEW_DECISION_APPLIED", "INFO", rows_affected=n_ok,
                  details=f"{n_ok} reviewed row(s) approved/corrected and loaded to silver")

    bad = flat.filter(F.col("decision") == "REJECT")
    n_bad = bad.count()
    if n_bad:
        (bad.select(F.lit(run_id).alias("run_id"), F.lit(entity).alias("entity"), "source_file", "issue_type",
                    F.lit("ROW").alias("scope"), "column_name", "record_json", "risk_score", "details",
                    F.current_timestamp().alias("rejected_at"), F.lit("REJECTED_BY_REVIEWER").alias("reason"))
           .write.mode("append").saveAsTable(T("dq_ops", "rejected_records")))
        audit.add("REVIEW_DECISION_APPLIED", "INFO", rows_affected=n_bad,
                  details=f"{n_bad} reviewed row(s) rejected by reviewer")

# COMMAND ----------

# ---------------- COLUMN-level items (schema mappings) ----------------
learned, reprocess, reject_files = [], set(), set()
for r in j.filter("scope = 'COLUMN'").collect():
    if r["decision"] in ("APPROVE", "CORRECT") and r["source_column"]:
        target = r["corrected_value"] if (r["decision"] == "CORRECT" and r["corrected_value"]) else r["target_column"]
        if target in canon:
            learned.append((target, r["source_column"].strip().lower(), r["reviewed_by"], r["review_id"]))
            reprocess.add(r["source_file"])
        else:
            print("Ignoring decision, unknown canonical column:", target)
    elif r["decision"] == "REJECT":
        reject_files.add(r["source_file"])

if learned:
    (spark.createDataFrame(learned, "canonical_column string, alias string, approved_by string, source_review_id string")
          .withColumn("approved_at", F.current_timestamp()).createOrReplaceTempView("_learn"))
    spark.sql(f"MERGE INTO {T('dq_ops','learned_synonyms')} t USING _learn s "
              f"ON t.canonical_column = s.canonical_column AND t.alias = s.alias WHEN NOT MATCHED THEN INSERT *")
    audit.add("REVIEW_DECISION_APPLIED", "INFO", rows_affected=len(learned),
              details="learned aliases: " + ", ".join(f"{a}->{c}" for c, a, _, _ in learned))
quote = lambda fs: ", ".join("'" + f + "'" for f in fs)
if reprocess:
    spark.sql(f"UPDATE {T('dq_ops','processed_files')} SET status='REPROCESS' "
              f"WHERE source_file IN ({quote(reprocess)}) AND status='HALTED'")
if reject_files:
    spark.sql(f"UPDATE {T('dq_ops','processed_files')} SET status='REJECTED_BATCH' "
              f"WHERE source_file IN ({quote(reject_files)}) AND status='HALTED'")

# COMMAND ----------

# mark everything we handled as RESOLVED
j.select("review_id", "decision", "reviewed_by").createOrReplaceTempView("_resolved")
spark.sql(f"MERGE INTO {T('dq_ops','review_queue')} t USING _resolved s ON t.review_id = s.review_id "
          f"WHEN MATCHED THEN UPDATE SET t.status='RESOLVED', t.resolution=s.decision, "
          f"t.resolved_by=s.reviewed_by, t.resolved_at=current_timestamp()")
audit.to_spark(spark).withColumn("source_file", F.lit(None).cast("string")).write.mode("append") \
     .saveAsTable(T("dq_ops", "audit_log")) if audit.rows else None
print("done")

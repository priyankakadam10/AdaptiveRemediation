# Databricks notebook source
# MAGIC %md
# MAGIC # Review console
# MAGIC 1. Look at the pending items below.
# MAGIC 2. Fill the widgets (`review_id`, `decision`, optional `corrected_value`) and run the last cell.
# MAGIC    The decision is stored in `dq_ops.review_decisions`, which **triggers** the apply job automatically.
# MAGIC
# MAGIC * `APPROVE` – accept the row / the proposed column mapping as is
# MAGIC * `CORRECT` – row: put the corrected value into `column_name`; column: give the right canonical column name
# MAGIC * `REJECT` – drop the row / reject the file

# COMMAND ----------

from pyspark.sql import functions as F
dbutils.widgets.text("catalog", "dq_platform")
dbutils.widgets.text("review_id", "")
dbutils.widgets.dropdown("decision", "APPROVE", ["APPROVE", "CORRECT", "REJECT"])
dbutils.widgets.text("corrected_value", "")
catalog = dbutils.widgets.get("catalog")
T = lambda schema, name: f"`{catalog}`.`{schema}`.`{name}`"

display(spark.table(T("dq_ops", "review_queue")).filter("status = 'PENDING'")
        .select("review_id", "source_file", "issue_type", "scope", "column_name", "source_column",
                "target_column", "confidence", "risk_score", "record_json", "details", "created_at")
        .orderBy("created_at"))

# COMMAND ----------

review_id = dbutils.widgets.get("review_id").strip()
if review_id:
    me = spark.sql("SELECT current_user()").first()[0]
    (spark.createDataFrame([(review_id, dbutils.widgets.get("decision"), dbutils.widgets.get("corrected_value") or None, me)],
        "review_id string, decision string, corrected_value string, reviewed_by string")
        .withColumn("reviewed_at", F.current_timestamp())
        .write.mode("append").saveAsTable(T("dq_ops", "review_decisions")))
    print("Decision saved – the apply job will start shortly.")
else:
    print("Enter a review_id in the widget to submit a decision.")

# Databricks notebook source
# MAGIC %md
# MAGIC # Task 1 – Ingest to bronze
# MAGIC Appends every **new** file from the landing volume to `bronze.<entity>_raw` exactly as received (no fixing),
# MAGIC adds lineage columns, and records the file's original column list in `bronze.ingestion_log`.

# COMMAND ----------

import uuid
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "dq_platform")
dbutils.widgets.text("entity", "mifrs_tran")
dbutils.widgets.text("csv_delimiter", ";")
catalog, entity = dbutils.widgets.get("catalog"), dbutils.widgets.get("entity")
delim = dbutils.widgets.get("csv_delimiter") or ","
T = lambda schema, name: f"`{catalog}`.`{schema}`.`{name}`"

landing = f"/Volumes/{catalog}/bronze/landing/{entity}"
raw_tbl, log_tbl = T("bronze", f"{entity}_raw"), T("bronze", "ingestion_log")
batch_id = str(uuid.uuid4())

def read_file(p):
    if p.endswith(".csv"):     return spark.read.option("header", True).option("sep", delim).csv(p)          # all strings = true raw
    if p.endswith(".json"):    return spark.read.option("multiLine", True).json(p)
    if p.endswith(".parquet"): return spark.read.parquet(p)
    return None

done = {r["source_file"] for r in spark.table(log_tbl).filter(F.col("entity") == entity).select("source_file").collect()}
files = sorted([f for f in dbutils.fs.ls(landing) if not f.isDir()], key=lambda f: f.modificationTime)

# COMMAND ----------

ingested = 0
for f in files:
    p = f.path.replace("dbfs:", "", 1)
    if p in done:
        continue
    df = read_file(p)
    if df is None:
        print("Skipping unsupported file:", p); continue
    cols, n = df.columns, df.count()
    (df.withColumn("_source_file", F.lit(p))
       .withColumn("_ingested_at", F.current_timestamp())
       .withColumn("_batch_id", F.lit(batch_id))
       .write.mode("append").option("mergeSchema", "true").saveAsTable(raw_tbl))
    (spark.createDataFrame([(p, entity, batch_id, cols, n)],
        "source_file string, entity string, batch_id string, columns array<string>, row_count long")
       .withColumn("ingested_at", F.current_timestamp())
       .write.mode("append").saveAsTable(log_tbl))
    ingested += 1
    print(f"Ingested {p}: {n} rows, columns={cols}")
print("New files ingested:", ingested)

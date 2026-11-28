# Databricks notebook source
# MAGIC %md
# MAGIC # Task 3 – Notify
# MAGIC Builds one message per run: **what was auto-fixed** and **what needs human review**.
# MAGIC Always saved to `dq_ops.notifications`; also sent to Slack/Teams-style webhook and/or e-mail if the
# MAGIC secrets exist in secret scope `dq` (see README).

# COMMAND ----------

import smtplib, uuid
from email.mime.text import MIMEText
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "dq_platform")
dbutils.widgets.text("entity", "mifrs_tran")
dbutils.widgets.text("run_ids", "")            # optional manual override: comma-separated run ids
catalog, entity = dbutils.widgets.get("catalog"), dbutils.widgets.get("entity")
T = lambda schema, name: f"`{catalog}`.`{schema}`.`{name}`"

run_ids = [r for r in dbutils.widgets.get("run_ids").split(",") if r.strip()]
for task in ("apply_decisions", "remediate"):
    try:
        v = dbutils.jobs.taskValues.get(taskKey=task, key="run_id", default=None, debugValue=None)
        if v: run_ids.append(v)
    except Exception:
        pass
run_ids = list(dict.fromkeys(run_ids))
print("run ids:", run_ids)

# COMMAND ----------

audit = spark.table(T("dq_ops", "audit_log")).filter(F.col("run_id").isin(run_ids))
if not run_ids or audit.limit(1).count() == 0:
    dbutils.notebook.exit("nothing to report")

# ---- AUTO_FIX lane summary ----
fix_lines = []
for r in audit.filter("action = 'AUTO_FIX'").collect():
    if r["issue_type"] == "SCHEMA_ALIAS":
        fix_lines.append(f"  - column renamed: {r['details']} (risk {r['risk_score']}, confidence {r['confidence']})")
    elif r["issue_type"] == "DUPLICATE_ROW":
        fix_lines.append(f"  - {r['rows_affected']} duplicate row(s) removed")
    else:
        fix_lines.append(f"  - {r['issue_type']}: {r['details']}")

# ---- REVIEW lane summary ----
pending = spark.table(T("dq_ops", "review_queue")).filter(F.col("run_id").isin(run_ids) & (F.col("status") == "PENDING"))
rev_rows = pending.groupBy("issue_type", "scope").count().collect()
n_pending = sum(r["count"] for r in rev_rows)
rev_lines = [f"  - {r['issue_type']} ({r['scope'].lower()}-level): {r['count']}" for r in rev_rows]

# ---- REJECT lane + file outcomes ----
n_rej = spark.table(T("dq_ops", "rejected_records")).filter(F.col("run_id").isin(run_ids)).count()
files = spark.table(T("dq_ops", "processed_files")).filter(F.col("run_id").isin(run_ids)).collect()
blocked = [f"  - {f['source_file'].split('/')[-1]}: {f['status']}" for f in files if f["status"] != "PROCESSED"]
applied = [f"  - {r['details']}" for r in audit.filter("issue_type = 'REVIEW_DECISION_APPLIED'").collect()]

try:
    ws = spark.conf.get("spark.databricks.workspaceUrl")
    link = f"https://{ws}/explore/data/{catalog}/dq_ops/review_queue"
except Exception:
    link = f"{catalog}.dq_ops.review_queue"

action_required = n_pending > 0 or bool(blocked)
subject = (f"[DQ] ACTION REQUIRED - {n_pending} item(s) need review" if action_required
           else "[DQ] Auto-fix summary - no review needed")
parts = [f"Entity: {entity}", ""]
parts += ["AUTO-FIXED:"] + (fix_lines or ["  - nothing needed fixing"])
if applied: parts += ["", "REVIEW DECISIONS APPLIED:"] + applied
parts += ["", f"NEEDS REVIEW ({n_pending}):"] + (rev_lines or ["  - none"])
if blocked: parts += ["", "FILES NOT LOADED TO SILVER:"] + blocked
parts += ["", f"REJECTED RECORDS: {n_rej}"]
if action_required:
    parts += ["", f"Review queue: {link}",
              "Submit decisions with notebook 50_review_console or INSERT INTO dq_ops.review_decisions."]
body = "\n".join(parts)
print(subject); print(body)

# COMMAND ----------

def log_note(channel, recipient, status):
    (spark.createDataFrame([(",".join(run_ids), channel, recipient, subject, body, status)],
        "run_id string, channel string, recipient string, subject string, body string, status string")
        .withColumn("created_at", F.current_timestamp()).write.mode("append").saveAsTable(T("dq_ops", "notifications")))

log_note("TABLE", "dq_ops.notifications", "SAVED")

def secret(key):
    try: return dbutils.secrets.get("dq", key)
    except Exception: return None

# Slack-style webhook ({"text": ...}). For Teams, use a Workflows/Power Automate webhook and adapt the payload.
url = secret("webhook_url")
if url:
    try:
        import requests
        resp = requests.post(url, json={"text": f"*{subject}*\n```{body}```"}, timeout=15)
        log_note("WEBHOOK", "webhook", f"HTTP {resp.status_code}")
    except Exception as e:
        log_note("WEBHOOK", "webhook", f"FAILED: {str(e)[:200]}")

host, user, pwd, to = secret("smtp_host"), secret("smtp_user"), secret("smtp_password"), secret("mail_to")
if host and user and pwd and to:
    try:
        msg = MIMEText(body); msg["Subject"], msg["From"], msg["To"] = subject, user, to
        with smtplib.SMTP(host, 587, timeout=20) as s:
            s.starttls(); s.login(user, pwd); s.sendmail(user, [x.strip() for x in to.split(",")], msg.as_string())
        log_note("EMAIL", to, "SENT")
    except Exception as e:
        log_note("EMAIL", to, f"FAILED: {str(e)[:200]}")

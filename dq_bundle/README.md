# Adaptive Risk-Based Auto-Remediation – Databricks bundle

```
databricks.yml                 bundle config (catalog name, workspace host, notify email)
resources/dq_jobs.yml          2 jobs: file-arrival pipeline + review-decision pipeline
configs/                       canonical_schema / column_synonyms / risk_rules (your existing JSONs)
src/remediation_core.py        all algorithm logic (schema matching, risk engine, remediation, validation)
src/setup/01_setup.py          creates catalog, schemas, volume, tables (run once)
src/notebooks/10_ingest_bronze.py   landing volume -> bronze
src/notebooks/20_remediate.py       bronze -> AUTO_FIX / REVIEW / REJECT lanes
src/notebooks/30_notify.py          summary message (table + webhook + email)
src/notebooks/40_apply_review_decisions.py   applies reviewer decisions, learns aliases, re-runs files
src/notebooks/50_review_console.py  small UI for reviewers
tools/columns.txt + generate.py  column list -> configs/*.json + sample_data/*.csv
sample_data/                   3 semicolon-separated test files (clean, drift+errors, missing key)
examples/customer/             the earlier 4-column customer example
```

## Data model
| Schema | Tables |
|---|---|
| `bronze` | `customer_raw`, `ingestion_log`, volume `landing` |
| `silver` | `customer` (AUTO_FIX lane output) |
| `dq_ops` | `audit_log`, `review_queue`, `rejected_records`, `review_decisions`, `learned_synonyms`, `processed_files`, `notifications` |

## Setup in VS Code
1. Install VS Code, the **Databricks** extension, and the Databricks CLI (`brew install databricks` / `winget install Databricks.DatabricksCLI`).
2. `databricks auth login --host https://<your-workspace-url>`
3. Open this folder in VS Code. Edit `databricks.yml`: `host`, `catalog`, `notify_email`.
4. Run `src/setup/01_setup.py` once on Databricks (extension: *Run File on Databricks*, or import it in the workspace and Run all).
5. Deploy: `databricks bundle validate` then `databricks bundle deploy -t dev`.
6. Test: copy a sample file into the landing volume (the job starts by itself ~1 min later):
   `databricks fs cp sample_data/YB_MIFRS_TRAN_batch1_clean.csv dbfs:/Volumes/<catalog>/bronze/landing/mifrs_tran/`
   (or upload through Catalog > bronze > landing in the UI).

## Notifications (optional channels)
```
databricks secrets create-scope dq
databricks secrets put-secret dq webhook_url   --string-value "https://hooks.slack.com/services/..."
databricks secrets put-secret dq smtp_host     --string-value "smtp.gmail.com"
databricks secrets put-secret dq smtp_user     --string-value "you@gmail.com"
databricks secrets put-secret dq smtp_password --string-value "<app password>"
databricks secrets put-secret dq mail_to       --string-value "reviewer1@x.com,reviewer2@x.com"
```
No-code alternative: SQL editor > save this query > **Create alert** (trigger when `pending > 0`, add email/Slack destination):
```sql
SELECT COUNT(*) AS pending FROM <catalog>.dq_ops.review_queue WHERE status = 'PENDING'
```

## Reviewing
Open `50_review_console`, copy a `review_id`, choose APPROVE / CORRECT / REJECT, run the last cell.
Or in SQL:
```sql
INSERT INTO <catalog>.dq_ops.review_decisions VALUES ('<review_id>', 'CORRECT', 'amit@gmail.com', current_user(), current_timestamp());
```

## Using your real column names
`tools/columns.txt` has 34 columns: 3 exact names from the screenshot, 1 partial name and placeholders (`PH05_...`).
1. Copy the full header line of the real CSV (semicolon separated) into `tools/header_line.txt` (one line).
2. Edit `tools/columns.txt` for datatype (`string/integer/double`), `mandatory` (true/false) and `kind` (only used for fake sample values; `id` = key column, gets business impact 1.0).
3. `python tools/generate.py` regenerates `configs/*.json` and the 3 sample files.
4. Dataset name and delimiter are bundle variables in `databricks.yml` (`entity`, `csv_delimiter`).
Bronze/silver tables use Delta column mapping, so names with spaces (e.g. `YA_MORGSI_Organization view`) work.
Use synthetic data only in samples; do not commit real company data.

"""
remediation_core.py  --  Databricks-ready version of the adaptive risk-based
auto-remediation logic (schema matching, risk scoring, Auto Fix / Review / Reject,
post-repair validation, audit trail).

Place this file next to run_remediation.py inside your Databricks Git folder.
pyspark is imported lazily so the pure-Python parts can be unit-tested anywhere.
"""
import json
import os
from datetime import datetime, timezone

try:
    from rapidfuzz import fuzz

    def _lev(a, b):
        return fuzz.ratio(a, b) / 100.0
except ImportError:  # lets the module import / test without rapidfuzz
    from difflib import SequenceMatcher

    def _lev(a, b):
        return SequenceMatcher(None, a, b).ratio()

SPARK_TYPES = {
    "string": "string", "integer": "int", "int": "int", "long": "bigint",
    "double": "double", "float": "double", "boolean": "boolean",
    "date": "date", "timestamp": "timestamp",
}

# Confidence that a *correction* exists when we have no repair for a row-level
# problem (nulls, bad types, out-of-range values). Low => higher risk.
NO_REPAIR_CONFIDENCE = 0.1


class ValidationError(Exception):
    """Raised when post-repair validation fails (nothing is written)."""


# --------------------------------------------------------------------------
# Config
# --------------------------------------------------------------------------
def load_configs(config_dir):
    cfg = {}
    for name in ("canonical_schema", "column_synonyms", "risk_rules"):
        with open(os.path.join(config_dir, f"{name}.json"), "r") as f:
            cfg[name] = json.load(f)
    return cfg


# --------------------------------------------------------------------------
# Risk engine (same formulas as src/risk_engine.py, minus the debug prints)
# --------------------------------------------------------------------------
class RiskEngine:
    def __init__(self, rules):
        self.rules = rules

    def score(self, issue_type, column_name, confidence):
        severity = self.rules["severity"].get(issue_type, 0.5)
        impact = self.rules["business_impact"].get(column_name, 0.5)
        penalty = 1 - confidence
        if issue_type == "SCHEMA_ALIAS":
            s = severity * 0.6 + penalty * 0.4
        else:
            s = severity * 0.4 + impact * 0.4 + penalty * 0.2
        return round(s, 3)

    def decide(self, score):
        t = self.rules["thresholds"]
        if score <= t["auto_fix"]:
            return "AUTO_FIX"
        if score <= t["review"]:
            return "REVIEW"
        return "REJECT"


# --------------------------------------------------------------------------
# Audit log + review queue (collected in memory, written once as Delta)
# --------------------------------------------------------------------------
class AuditLog:
    def __init__(self, run_id, entity):
        self.run_id, self.entity, self.rows = run_id, entity, []

    def add(self, issue_type, action, column_name=None, risk_score=None,
            confidence=None, rows_affected=None, details=None):
        self.rows.append(dict(
            run_id=self.run_id, entity=self.entity,
            ts=datetime.now(timezone.utc), issue_type=issue_type,
            column_name=column_name, action=action, risk_score=risk_score,
            confidence=confidence, rows_affected=rows_affected, details=details))

    def to_spark(self, spark):
        from pyspark.sql.types import (StructType, StructField, StringType,
                                       TimestampType, DoubleType, LongType)
        schema = StructType([
            StructField("run_id", StringType()), StructField("entity", StringType()),
            StructField("ts", TimestampType()), StructField("issue_type", StringType()),
            StructField("column_name", StringType()), StructField("action", StringType()),
            StructField("risk_score", DoubleType()), StructField("confidence", DoubleType()),
            StructField("rows_affected", LongType()), StructField("details", StringType()),
        ])
        return spark.createDataFrame(self.rows, schema=schema)


REVIEW_COLS = ["run_id", "entity", "issue_type", "scope", "column_name",
               "source_column", "target_column", "record_json", "confidence",
               "risk_score", "action", "details", "created_at"]


class ReviewQueue:
    """Column-level items (schema mappings) + row-level items (bad records)."""

    def __init__(self, run_id, entity):
        self.run_id, self.entity = run_id, entity
        self.column_items, self.row_dfs = [], []

    def add_column_item(self, issue_type, column_name, source_column, target_column,
                        confidence, risk_score, action, details):
        self.column_items.append(dict(
            run_id=self.run_id, entity=self.entity, issue_type=issue_type,
            scope="COLUMN", column_name=column_name, source_column=source_column,
            target_column=target_column, record_json=None, confidence=confidence,
            risk_score=risk_score, action=action, details=details,
            created_at=datetime.now(timezone.utc)))

    def add_rows(self, bad_df, data_cols, issue_type, column_name, confidence,
                 risk_score, action, details):
        from pyspark.sql import functions as F
        self.row_dfs.append(bad_df.select(
            F.lit(self.run_id).alias("run_id"), F.lit(self.entity).alias("entity"),
            F.lit(issue_type).alias("issue_type"), F.lit("ROW").alias("scope"),
            F.lit(column_name).alias("column_name"),
            F.lit(None).cast("string").alias("source_column"),
            F.lit(None).cast("string").alias("target_column"),
            F.to_json(F.struct(*[F.col(f"`{c}`") for c in data_cols])).alias("record_json"),
            F.lit(confidence).cast("double").alias("confidence"),
            F.lit(risk_score).cast("double").alias("risk_score"),
            F.lit(action).alias("action"), F.lit(details).alias("details"),
            F.current_timestamp().alias("created_at")))

    def to_spark(self, spark):
        from pyspark.sql.types import (StructType, StructField, StringType,
                                       TimestampType, DoubleType)
        schema = StructType([
            StructField("run_id", StringType()), StructField("entity", StringType()),
            StructField("issue_type", StringType()), StructField("scope", StringType()),
            StructField("column_name", StringType()), StructField("source_column", StringType()),
            StructField("target_column", StringType()), StructField("record_json", StringType()),
            StructField("confidence", DoubleType()), StructField("risk_score", DoubleType()),
            StructField("action", StringType()), StructField("details", StringType()),
            StructField("created_at", TimestampType()),
        ])
        out = spark.createDataFrame(self.column_items, schema=schema)
        for d in self.row_dfs:
            out = out.unionByName(d.select(*REVIEW_COLS))
        return out


# --------------------------------------------------------------------------
# Schema matching: dictionary -> (Levenshtein + sentence-embedding) -> 1:1 rule
# --------------------------------------------------------------------------
class SchemaMatcher:
    def __init__(self, synonyms, target_columns, model_name_or_path="all-MiniLM-L6-v2",
                 use_semantic=True, min_candidate_score=0.35):
        self.targets = list(target_columns)
        self.synonyms = {c: [a.lower() for a in al] for c, al in synonyms.items()}
        self.min_candidate_score = min_candidate_score
        self.model = self.target_emb = None
        if use_semantic:
            try:
                from sentence_transformers import SentenceTransformer
                self.model = SentenceTransformer(model_name_or_path)
                self.target_emb = self.model.encode(self.targets, normalize_embeddings=True)
            except Exception as e:  # no internet / model missing on the cluster
                print(f"[WARN] semantic model unavailable ({e}); using Levenshtein only")

    def _match_one(self, src):
        s = src.strip().lower()
        for canon, aliases in self.synonyms.items():
            if s == canon.lower():
                return canon, 1.0, "EXACT"
            if s in aliases:
                return canon, 0.95, "DICTIONARY"
        sem = None
        if self.model is not None:
            emb = self.model.encode([s], normalize_embeddings=True)[0]
            sem = [max(0.0, float(emb @ t)) for t in self.target_emb]
        best, best_score = None, 0.0
        for i, tgt in enumerate(self.targets):
            lev = _lev(s, tgt.lower())
            score = 0.4 * lev + 0.6 * sem[i] if sem is not None else lev
            if score > best_score:
                best, best_score = tgt, score
        if best_score < self.min_candidate_score:
            return None, round(best_score, 2), "NO_MATCH"
        return best, round(best_score, 2), ("AI" if sem is not None else "FUZZY_ONLY")

    def match_schema(self, source_columns):
        maps = {}
        for src in source_columns:
            tgt, conf, mtype = self._match_one(src)
            maps[src] = {"matched_column": tgt, "confidence": conf, "match_type": mtype}
        # one-to-one: if several sources want the same target, best one wins
        by_target = {}
        for src, m in maps.items():
            if m["matched_column"]:
                by_target.setdefault(m["matched_column"], []).append(src)
        for tgt, srcs in by_target.items():
            if len(srcs) > 1:
                srcs.sort(key=lambda s: (-maps[s]["confidence"], s != tgt))
                for loser in srcs[1:]:
                    maps[loser]["conflict_with"] = srcs[0]
        return maps


def remediate_schema(df, mappings, risk, audit, queue, min_auto_confidence=0.60):
    rename = {}
    for src, m in mappings.items():
        tgt, conf = m["matched_column"], m["confidence"]
        if tgt is None:
            audit.add("EXTRA_COLUMN", "PASSTHROUGH", src, confidence=conf,
                      details=f"{src}: no canonical match, kept unchanged")
            continue
        if src == tgt:
            continue
        score = risk.score("SCHEMA_ALIAS", tgt, conf)
        action = risk.decide(score)
        detail = f"{src} -> {tgt} ({m['match_type']})"
        if m.get("conflict_with"):
            action = "REVIEW"
            detail += f"; one-to-one conflict with '{m['conflict_with']}'"
        elif action == "AUTO_FIX" and conf < min_auto_confidence:
            action = "REVIEW"
            detail += f"; confidence below {min_auto_confidence}"
        audit.add("SCHEMA_ALIAS", action, tgt, score, conf, None, detail)
        if action == "AUTO_FIX":
            rename[src] = tgt
        else:
            queue.add_column_item("SCHEMA_ALIAS", tgt, src, tgt, conf, score, action, detail)
    for src, tgt in rename.items():
        df = df.withColumnRenamed(src, tgt)
    return df


# --------------------------------------------------------------------------
# Row-level helpers
# --------------------------------------------------------------------------
def _quarantine(df, bad_cond, hold, queue, audit, risk, data_cols,
                issue_type, column, confidence, details):
    """Send rows matching bad_cond to the review queue; optionally hold them back."""
    from pyspark.sql import functions as F
    bad_cond = F.coalesce(bad_cond, F.lit(False))
    bad = df.filter(bad_cond)
    n = bad.count()
    if n == 0:
        return df, 0
    score = risk.score(issue_type, column, confidence)
    action = risk.decide(score)
    if action == "AUTO_FIX":      # no automatic repair exists for these issues
        action = "REVIEW"
    queue.add_rows(bad, data_cols, issue_type, column, confidence, score, action, details)
    audit.add(issue_type, action, column, score, confidence, n, f"{n} row(s): {details}")
    if hold:
        df = df.filter(~bad_cond)
    return df, n


def _detect_outlier_ids(spark, df, column, contamination=0.05):
    """Isolation Forest on one numeric column; returns Spark DF of flagged _rid."""
    from sklearn.ensemble import IsolationForest
    pdf = df.select("_rid", column).filter(df[column].isNotNull()).toPandas()
    model = IsolationForest(contamination=contamination, random_state=42)
    pdf["anomaly"] = model.fit_predict(pdf[[column]])
    return spark.createDataFrame(pdf.loc[pdf["anomaly"] == -1, ["_rid"]])


# --------------------------------------------------------------------------
# End-to-end remediation for one batch
# --------------------------------------------------------------------------
def run_remediation(spark, df, cfg, run_id, entity="customer", hold_review_rows=True,
                    range_rules=None, anomaly_columns=None, min_anomaly_rows=50,
                    model_name_or_path="all-MiniLM-L6-v2", use_semantic=True,
                    min_auto_confidence=0.60, min_candidate_score=0.35):
    from pyspark.sql import functions as F

    range_rules = {"customer_age": (0, 120)} if range_rules is None else range_rules
    anomaly_columns = ["customer_age"] if anomaly_columns is None else anomaly_columns
    schema = cfg["canonical_schema"]
    risk = RiskEngine(cfg["risk_rules"])
    audit, queue = AuditLog(run_id, entity), ReviewQueue(run_id, entity)
    rows_in = df.count()

    # 1. schema matching + auto-remediation
    matcher = SchemaMatcher(cfg["column_synonyms"], list(schema), model_name_or_path,
                            use_semantic, min_candidate_score)
    mappings = matcher.match_schema(df.columns)
    df = remediate_schema(df, mappings, risk, audit, queue, min_auto_confidence)

    # 2. missing canonical columns
    halted = False
    for col, rules in schema.items():
        if col in df.columns:
            continue
        if rules.get("mandatory"):
            score = risk.score("MISSING_CRITICAL_COLUMN", col, 0.0)
            action = "REJECT" if risk.decide(score) == "REJECT" else "REVIEW"
            msg = f"mandatory column '{col}' missing after schema remediation"
            audit.add("MISSING_CRITICAL_COLUMN", action, col, score, 0.0, None, msg)
            queue.add_column_item("MISSING_CRITICAL_COLUMN", col, None, col, 0.0, score, action, msg)
            halted = True
        else:
            df = df.withColumn(col, F.lit(None).cast(SPARK_TYPES.get(rules["datatype"], "string")))
            audit.add("MISSING_OPTIONAL_COLUMN", "AUTO_FIX", col, details=f"added null column '{col}'")

    def _finish(clean, validation_passed):
        audit.add("RUN_SUMMARY", "INFO", details=f"rows_in={rows_in}; halted={halted}")
        return dict(clean_df=clean, review_df=queue.to_spark(spark),
                    audit_df=audit.to_spark(spark), halted=halted, rows_in=rows_in,
                    validation_passed=validation_passed, mappings=mappings)

    if halted:
        return _finish(None, False)

    # 3. exact duplicates -> auto-fix by policy (original stays in bronze)
    before = df.count()
    df = df.dropDuplicates()
    removed = before - df.count()
    if removed:
        score = risk.score("DUPLICATE_ROW", "__row__", 1.0)
        audit.add("DUPLICATE_ROW", "AUTO_FIX", None, score, 1.0, removed,
                  f"{removed} exact duplicate row(s) removed")

    data_cols = list(df.columns)
    df = df.withColumn("_rid", F.sha2(F.to_json(F.struct(
        *[F.col(f"`{c}`") for c in data_cols])), 256))
    q = dict(hold=hold_review_rows, queue=queue, audit=audit, risk=risk, data_cols=data_cols)

    # 4. blanks -> null, then type validation / casting to canonical datatypes
    for col in schema:
        c = F.col(f"`{col}`")
        df = df.withColumn(col, F.when(F.trim(c.cast("string")) == "", F.lit(None)).otherwise(c))
    for col, rules in schema.items():
        t = SPARK_TYPES.get(rules["datatype"], "string")
        if t == "string":
            df = df.withColumn(col, F.col(f"`{col}`").cast("string"))
            continue
        casted = F.expr(f"try_cast(`{col}` AS {t})")
        bad = F.col(f"`{col}`").isNotNull() & casted.isNull()
        df, _ = _quarantine(df, bad, issue_type="INVALID_DATATYPE", column=col,
                            confidence=NO_REPAIR_CONFIDENCE,
                            details=f"value not castable to {t}", **q)
        df = df.withColumn(col, casted)

    # 5. mandatory nulls
    for col, rules in schema.items():
        if rules.get("mandatory"):
            df, _ = _quarantine(df, F.col(f"`{col}`").isNull(), issue_type="NULL_MANDATORY",
                                column=col, confidence=NO_REPAIR_CONFIDENCE,
                                details=f"{col} is null/blank", **q)

    # 6. range rules (e.g. age 0..120)
    for col, (lo, hi) in range_rules.items():
        if col in df.columns:
            c = F.col(f"`{col}`")
            df, _ = _quarantine(df, (c < lo) | (c > hi), issue_type="INVALID_AGE" if col == "customer_age" else "INVALID_RANGE",
                                column=col, confidence=NO_REPAIR_CONFIDENCE,
                                details=f"{col} outside [{lo}, {hi}]", **q)

    # 7. Isolation Forest outliers (only when there is enough data)
    for col in anomaly_columns:
        if col not in df.columns:
            continue
        if df.filter(F.col(f"`{col}`").isNotNull()).count() < min_anomaly_rows:
            audit.add("ANOMALY_CHECK", "SKIPPED", col, details=f"fewer than {min_anomaly_rows} rows")
            continue
        flags = _detect_outlier_ids(spark, df, col).withColumn("_flag", F.lit(True))
        df = df.join(flags, "_rid", "left")
        df, _ = _quarantine(df, F.col("_flag").isNotNull(), issue_type="ANOMALY_OUTLIER",
                            column=col, confidence=0.5,
                            details="Isolation Forest flagged value", **q)
        df = df.drop("_flag")

    # 8. post-repair validation (fail => nothing is written)
    clean = df.drop("_rid")
    problems = [c for c in schema if c not in clean.columns]
    if hold_review_rows and not problems:
        for col, rules in schema.items():
            if rules.get("mandatory") and clean.filter(F.col(f"`{col}`").isNull()).count():
                problems.append(f"nulls remain in mandatory column {col}")
        for col, (lo, hi) in range_rules.items():
            if col in clean.columns and clean.filter(
                    (F.col(f"`{col}`") < lo) | (F.col(f"`{col}`") > hi)).count():
                problems.append(f"out-of-range values remain in {col}")
    if clean.count() != clean.dropDuplicates().count():
        problems.append("duplicates remain")
    if problems:
        audit.add("POST_REPAIR_VALIDATION", "FAILED", details="; ".join(problems))
        err = ValidationError("; ".join(problems))
        err.audit_df = audit.to_spark(spark)      # so the caller can still log the failure
        raise err
    audit.add("POST_REPAIR_VALIDATION", "PASSED", details="all checks passed")
    return _finish(clean, True)

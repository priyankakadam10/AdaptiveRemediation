#!/usr/bin/env python3
"""
Reads tools/columns.txt (and optionally tools/header_line.txt) and (re)writes:
  configs/canonical_schema.json, configs/column_synonyms.json, configs/risk_rules.json
  sample_data/YB_MIFRS_TRAN_batch{1,2,3}_*.csv      (semicolon separated, synthetic values)

header_line.txt = the real header line copied from the company CSV (';' separated).
Names are replaced by position; datatype/mandatory/kind stay as in columns.txt (edit them as needed).
Run:  python tools/generate.py
"""
import csv, json, os, random, re

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
random.seed(7)

# ---------- read spec ----------
spec = []
for line in open(os.path.join(ROOT, "tools", "columns.txt"), encoding="utf-8"):
    line = line.rstrip("\n")
    if not line.strip() or line.lstrip().startswith("#"):
        continue
    name, dtype, mand, kind = [x.strip() for x in line.split(";")[:4]]
    spec.append(dict(name=name, datatype=dtype, mandatory=mand.lower() == "true", kind=kind))

hp = os.path.join(ROOT, "tools", "header_line.txt")
if os.path.exists(hp) and open(hp, encoding="utf-8").read().strip():
    names = [n.strip() for n in open(hp, encoding="utf-8").read().strip().split(";") if n.strip()]
    for i, n in enumerate(names):
        if i < len(spec): spec[i]["name"] = n
        else: spec.append(dict(name=n, datatype="string", mandatory=False, kind="text"))
    spec = spec[:len(names)]
assert len({c["name"] for c in spec}) == len(spec), "duplicate column names"
print(f"{len(spec)} columns")

# ---------- configs ----------
cfgdir = os.path.join(ROOT, "configs")
os.makedirs(cfgdir, exist_ok=True)
canon = {c["name"]: {"datatype": c["datatype"], "mandatory": c["mandatory"]} for c in spec}

lower_us = lambda n: re.sub(r"\s+", "_", n.strip()).lower()
alias_owners = {}
for c in spec:
    alias_owners.setdefault(lower_us(c["name"]), set()).add(c["name"])
synonyms = {}
for c in spec:
    a = lower_us(c["name"])
    # only unambiguous aliases are allowed, otherwise two columns could steal each other's alias
    synonyms[c["name"]] = [a] if len(alias_owners[a]) == 1 and a != c["name"].lower() else []

old_rules = json.load(open(os.path.join(ROOT, "examples", "customer", "risk_rules.json")))
rules = {
    "severity": old_rules["severity"],
    "business_impact": {c["name"]: (1.0 if c["kind"] == "id" else 0.3) for c in spec},
    "thresholds": old_rules["thresholds"],
}
json.dump(canon, open(os.path.join(cfgdir, "canonical_schema.json"), "w"), indent=2)
json.dump(synonyms, open(os.path.join(cfgdir, "column_synonyms.json"), "w"), indent=2)
json.dump(rules, open(os.path.join(cfgdir, "risk_rules.json"), "w"), indent=2)

# ---------- sample data (synthetic) ----------
TEXTS = ["Mandate Alpha", "Mandate Beta", "Fund North", "Fund South", "Portfolio East", "Portfolio West"]
RATINGS = ["AAA", "AA1", "A2", "BBB1", "BBB2", "BB1"]

def val(kind, r):
    if kind == "id":       return str(10001 + (r % 3))
    if kind == "flag":     return random.choice(["R", "S"])
    if kind == "year":     return str(random.randint(2005, 2024))
    if kind == "text":     return random.choice(TEXTS)
    if kind == "smallint": return str(random.randint(1, 12))
    if kind == "bignum":   return str(random.randint(10**9, 10**10 - 1))
    if kind == "code":     return str(random.randint(10000, 99999))
    if kind == "isin":     return "XS" + str(random.randint(10**9, 10**10 - 1))   # fake, not a real ISIN
    if kind == "rating":   return random.choice(RATINGS)
    if kind == "status":   return random.choice(["HIST", "ACTV"])
    if kind == "alpha4":   return "".join(random.choice("ABCDEFGHKLMNPRSTUVWXYZ") for _ in range(4))
    if kind == "amount":   return f"{random.uniform(100, 99999):.2f}"
    if kind == "date":     return f"20{random.randint(10, 24)}-{random.randint(1, 12):02d}-{random.randint(1, 28):02d}"
    return ""                                                                     # blank / unknown

def rows(n):
    return [[val(c["kind"], r) for c in spec] for r in range(n)]

def write(fname, header, data):
    os.makedirs(os.path.join(ROOT, "sample_data"), exist_ok=True)
    with open(os.path.join(ROOT, "sample_data", fname), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, delimiter=";"); w.writerow(header); w.writerows(data)

names = [c["name"] for c in spec]
year_i = next(i for i, c in enumerate(spec) if c["kind"] == "year")

# batch 1: exact headers, one exact duplicate row  -> AUTO_FIX (dedup) only
d1 = rows(8); d1.append(list(d1[2]))
write("YB_MIFRS_TRAN_batch1_clean.csv", names, d1)

# batch 2: headers drifted (lower-case_with_underscores, first 3 key columns untouched) + bad data
hdr2 = names[:3] + [lower_us(n) for n in names[3:]]
d2 = rows(7)
d2[1][0] = ""                      # blank KEY column            -> high risk  -> REJECT lane (row)
d2[3][year_i] = "20x6"             # not an integer             -> REVIEW lane
d2[5][year_i] = ""                 # mandatory year is null     -> REVIEW lane
write("YB_MIFRS_TRAN_batch2_drift_and_errors.csv", hdr2, d2)

# batch 3: first mandatory key column missing -> whole file REJECT
write("YB_MIFRS_TRAN_batch3_missing_key_column.csv", names[1:], [r[1:] for r in rows(5)])
print("written: configs/*.json and sample_data/*.csv")

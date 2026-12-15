# Databricks notebook source
# MAGIC %md
# MAGIC # Point 2 - p5 - Unit tests for masking UDFs (gate before any policy is changed)
# MAGIC A wrong mask is a data leak, so mask logic is tested like application code: known input -> expected output.

# COMMAND ----------

catalog = dbutils.widgets.get("catalog")

# --- from-scratch dry run: the catalog does not exist yet, so there is nothing to compare against ---
try:
    _dry = dbutils.widgets.get("dry_run").lower() == "true"
except Exception:
    _dry = False
if _dry and catalog not in {r[0] for r in spark.sql("SHOW CATALOGS").collect()}:
    dbutils.notebook.exit(f"DRY RUN: {catalog} does not exist yet - task 01 creates it; this task will then create everything it owns")
g = f"{catalog}.gov"

CASES = [
    (f"{g}.mask_email('anna.muller12@example-mail.com')", "a****@example-mail.com"),
    (f"{g}.mask_email(NULL)",                             None),
    (f"{g}.mask_phone('+49 301 555 1234')",               "***-***-1234"),
    (f"{g}.mask_last4('123-45-6789')",                    "*******6789"),
    (f"{g}.mask_last4('123.456.789-01')",                 "**********9-01"),
    (f"{g}.mask_redact('Anna')",                          "[REDACTED]"),
    (f"cast({g}.mask_dob(DATE'1987-06-21') AS STRING)",   "1987-01-01"),
    (f"{g}.mask_phi('E11.9')",                            "[PHI]"),
    (f"cast({g}.filter_region('EU', 'EU') AS STRING)",    "true"),
    (f"cast({g}.filter_region('US', 'EU') AS STRING)",    "false"),
    (f"cast({g}.filter_region(NULL, 'EU') AS STRING)",    None),   # NULL region -> row hidden (fail closed)
]

try:
    dry_run = dbutils.widgets.get("dry_run").lower() == "true"
except Exception:
    dry_run = False
deployed = {r.routine_name for r in spark.sql(
    f"SELECT routine_name FROM {catalog}.information_schema.routines WHERE routine_schema = 'gov'").collect()}
failures = []
for expr, expected in CASES:
    fn = expr.split(f"{g}.")[1].split("(")[0]
    if dry_run and fn not in deployed:
        print(f"SKIP  {expr:60s} (function not deployed yet - dry run)")
        continue
    actual = spark.sql(f"SELECT {expr} AS v").first()["v"]
    status = "PASS" if actual == expected else "FAIL"
    print(f"{status}  {expr:60s} -> {actual!r}  (expected {expected!r})")
    if status == "FAIL":
        failures.append(expr)

# Property test: no mask may ever return the input unchanged for a non-trivial value
leak = spark.sql(f"""
  SELECT count(*) AS n FROM (SELECT 'someone@example.com' AS v)
  WHERE {g}.mask_email(v) = v OR {g}.mask_redact(v) = v OR {g}.mask_phi(v) = v
""").first()["n"]
if leak:
    failures.append("identity-leak property")

assert not failures, f"{len(failures)} UDF test(s) failed: {failures}"
print(f"\nAll {len(CASES)} cases + leak property passed.")

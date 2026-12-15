# Databricks notebook source
# MAGIC %md
# MAGIC # Point 2 - p5 - Drift check: does the platform still match the repo?
# MAGIC Runs at the end of every deploy and nightly. Checks:
# MAGIC 0. **Catalog / schema grants** vs `role_matrix.yaml` (a manual GRANT / REVOKE)
# MAGIC 1. **Table-level grants** in governed schemas (grants belong at schema level)
# MAGIC 2. **Policies** missing, unmanaged, or with different principals
# MAGIC 3. **Column tags**: a rule says a column must be tagged but it is not (that would switch a mask off)
# MAGIC
# MAGIC Findings go to `<catalog>.gov.governance_drift_log`.
# MAGIC **Severity:** `error` findings fail the task (alert e-mail). `warning` findings (grants to individual
# MAGIC users / non-hx principals, which this repo never touches) are logged only, unless `fail_on_warning=true`.
# MAGIC
# MAGIC Fixes vs. the first version: views are excluded from the tag check (they can't carry column tags the
# MAGIC same way), overrides in `classification_rules.yaml` are honoured, timestamps are timezone-aware.

# COMMAND ----------

# MAGIC %pip install pyyaml -q

# COMMAND ----------

import sys, datetime as dt
root = dbutils.widgets.get("bundle_root"); sys.path.append(f"{root}/lib")
import gov_lib
from databricks.sdk import WorkspaceClient

catalog = dbutils.widgets.get("catalog")

# --- from-scratch dry run: the catalog does not exist yet, so there is nothing to compare against ---
try:
    _dry = dbutils.widgets.get("dry_run").lower() == "true"
except Exception:
    _dry = False
if _dry and catalog not in {r[0] for r in spark.sql("SHOW CATALOGS").collect()}:
    dbutils.notebook.exit(f"DRY RUN: {catalog} does not exist yet - task 01 creates it; this task will then create everything it owns")
try:
    fail_on_warning = dbutils.widgets.get("fail_on_warning").lower() == "true"
except Exception:
    fail_on_warning = False
try:
    dry_run = dbutils.widgets.get("dry_run").lower() == "true"
except Exception:
    dry_run = False   # nightly job has no dry_run parameter -> real check
gov_dir = f"{root}/governance"
w = WorkspaceClient()
rules    = gov_lib.load(gov_dir, "classification_rules.yaml")
policies = gov_lib.load(gov_dir, "abac_policies.yaml")
findings = []   # (severity, kind, object, detail)
schemas = ",".join(f"'{s}'" for s in rules["in_scope_schemas"])

# COMMAND ----------

# 0. Catalog/schema grants vs role matrix
matrix = gov_lib.load(gov_dir, "role_matrix.yaml")
scoped = {"catalog_grants": {c: g for c, g in matrix["catalog_grants"].items() if c == catalog},
          "schema_grants":  {s: g for s, g in matrix["schema_grants"].items() if s.startswith(catalog + ".")}}
to_grant, to_revoke, unmanaged = gov_lib.grant_diff(gov_lib.desired_grants(scoped), gov_lib.current_grants(spark, scoped, gov_lib.declared_securables(gov_lib.load(gov_dir, "catalogs.yaml"), catalog)))
for g in to_grant:  findings.append(("error",   "grant_missing",   f"{g[0]} {g[1]}", f"{g[2]} should have {g[3]}"))
for g in to_revoke: findings.append(("error",   "grant_extra",     f"{g[0]} {g[1]}", f"{g[2]} has {g[3]} not in role_matrix.yaml"))
for g in unmanaged: findings.append(("warning", "grant_unmanaged", f"{g[0]} {g[1]}", f"{g[2]} (not an hxg_ group) has {g[3]}"))

# COMMAND ----------

# 1. Direct table grants in governed schemas
for r in spark.sql(f"""SELECT table_schema, table_name, grantee, privilege_type
                       FROM {catalog}.information_schema.table_privileges
                       WHERE table_schema IN ({schemas}) AND inherited_from = 'NONE'""").collect():
    sev = "error" if gov_lib.is_managed(r.grantee) else "warning"
    findings.append((sev, "table_grant", f"{r.table_schema}.{r.table_name}",
                     f"{r.grantee} has {r.privilege_type} granted directly on the table"))

# COMMAND ----------

# 2. Policies vs YAML
live = {p["name"]: p for p in w.api_client.do("GET", f"/api/2.1/unity-catalog/policies/CATALOG/{catalog}").get("policies", [])}
desired = {p["name"]: p for p in policies["policies"]}
for name in desired.keys() - live.keys():
    findings.append(("error", "policy_missing", name, "declared in YAML but not on the catalog"))
for name in live.keys() - desired.keys():
    findings.append(("warning", "policy_unmanaged", name, "exists on the catalog but not in YAML"))
for name in desired.keys() & live.keys():
    diffs = gov_lib.policy_differences(desired[name], live[name])
    if diffs:
        findings.append(("error", "policy_changed", name, "live differs from YAML: " + "; ".join(diffs)))

# COMMAND ----------

# 3. Required column tags present? (tables only, overrides honoured)
rule_by_col = {c.lower(): (r["tag"], r["value"]) for r in rules["column_rules"] for c in r["columns"]}
no_tag = {(o["table"], o["column"].lower(), o["tag"]) for o in (rules.get("overrides") or []) if o.get("value") is None}
tags = {(t.schema_name, t.table_name, t.column_name.lower(), t.tag_name): t.tag_value
        for t in spark.sql(f"SELECT * FROM {catalog}.information_schema.column_tags").collect()}
for c in spark.sql(f"""SELECT c.table_schema, c.table_name, c.column_name
                       FROM {catalog}.information_schema.columns c
                       JOIN {catalog}.information_schema.tables t
                         ON t.table_schema = c.table_schema AND t.table_name = c.table_name
                       WHERE c.table_schema IN ({schemas}) AND t.table_type IN ('MANAGED', 'EXTERNAL')""").collect():
    rule = rule_by_col.get(c.column_name.lower())
    if not rule or (f"{c.table_schema}.{c.table_name}", c.column_name.lower(), rule[0]) in no_tag:
        continue
    if tags.get((c.table_schema, c.table_name, c.column_name.lower(), rule[0])) != rule[1]:
        findings.append(("error", "column_tag_missing", f"{c.table_schema}.{c.table_name}.{c.column_name}",
                         f"expected {rule[0]}={rule[1]} -> mask/filter NOT active"))

# COMMAND ----------

now = dt.datetime.now(dt.timezone.utc)
rows = [(now, catalog, sev, k, obj, detail) for sev, k, obj, detail in findings]
schema = "checked_at timestamp, catalog string, severity string, kind string, object string, detail string"
if not dry_run:
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {catalog}.gov.governance_drift_log
                  (checked_at TIMESTAMP, catalog STRING, severity STRING, kind STRING, object STRING, detail STRING)""")
if rows:
    df = spark.createDataFrame(rows, schema)
    if not dry_run:   # a dry run shows the findings but never writes the log (the log feeds the drift alert)
        df.write.mode("append").option("mergeSchema", "true").saveAsTable(f"{catalog}.gov.governance_drift_log")
    display(df)
errors   = [f for f in findings if f[0] == "error"]
warnings = [f for f in findings if f[0] == "warning"]
print(f"{catalog}: {len(errors)} error(s), {len(warnings)} warning(s)")
if dry_run:
    dbutils.notebook.exit(f"DRY RUN: {len(errors)} drift error(s), {len(warnings)} warning(s) on {catalog} (not logged)")
assert not errors and not (fail_on_warning and warnings), \
    f"{len(errors)} drift error(s), {len(warnings)} warning(s) on {catalog} - see governance_drift_log"
print(f"No blocking drift on {catalog}.")

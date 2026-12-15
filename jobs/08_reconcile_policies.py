# Databricks notebook source
# MAGIC %md
# MAGIC # Point 2 - p5 - Reconcile ABAC policies with `abac_policies.yaml`
# MAGIC * create / replace every policy in the file
# MAGIC * drop managed (`hxg_`-prefixed) policies that were removed from the file
# MAGIC * report, but never touch, policies created by hand with another prefix

# COMMAND ----------

# MAGIC %pip install pyyaml -q

# COMMAND ----------

import sys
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
    dry_run = dbutils.widgets.get("dry_run").lower() == "true"
except Exception:
    dry_run = False

try:
    allow_destructive = dbutils.widgets.get("allow_destructive").lower() == "true"
except Exception:
    allow_destructive = False
cfg     = gov_lib.load(f"{root}/governance", "abac_policies.yaml")
prefix  = cfg["managed_prefix"]
desired = {p["name"]: p for p in cfg["policies"]}
w = WorkspaceClient()

def list_policies():
    resp = w.api_client.do("GET", f"/api/2.1/unity-catalog/policies/CATALOG/{catalog}")
    return {p["name"]: p for p in resp.get("policies", [])}

current = list_policies()
print(f"{len(current)} policies on {catalog} before reconcile")

# COMMAND ----------

actions = []
for name, p in desired.items():
    sql = gov_lib.render_policy(p, catalog)
    if name not in current:
        actions.append(("CREATE", name, sql))
        continue
    diffs = gov_lib.policy_differences(p, current[name])
    if not diffs:
        actions.append(("NO CHANGE", name, None))
    elif allow_destructive:
        actions.append(("REPLACE (" + "; ".join(diffs) + ")", name, sql))
    else:
        actions.append(("DIFFERS, kept (" + "; ".join(diffs) + ")", name, None))
for name in current:
    if name not in desired:
        if name.startswith(prefix) and allow_destructive:
            actions.append(("DROP", name, f"DROP POLICY IF EXISTS {name} ON CATALOG {catalog}"))
        elif name.startswith(prefix):
            actions.append(("NOT IN YAML, kept (allow_destructive=false)", name, None))
        else:
            actions.append(("UNMANAGED (report only)", name, None))
for action, name, sql in actions:
    print(f"{action:60s} {name}")
    if sql and not dry_run:
        spark.sql(sql.replace("CREATE OR REPLACE POLICY", "CREATE POLICY") if action == "CREATE" else sql)
display(spark.createDataFrame([(a, n) for a, n, _ in actions], "action string, policy string"))

# COMMAND ----------

after = list_policies()
missing = set(desired) - set(after)
assert dry_run or not missing, f"Policies missing after reconcile: {missing}"
print(f"Reconciled: {len(desired)} managed policies on {catalog}" + ("  (DRY RUN)" if dry_run else ""))
display(spark.sql(f"SHOW POLICIES ON CATALOG {catalog}"))

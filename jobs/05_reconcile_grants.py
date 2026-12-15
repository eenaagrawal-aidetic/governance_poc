# Databricks notebook source
# MAGIC %md
# MAGIC # Point 2 - p5 - Reconcile GRANTs with `governance/role_matrix.yaml` (RBAC as code)
# MAGIC * missing grant to a managed principal (`hxg_*`, `account users`) -> **GRANT**
# MAGIC * extra grant to a managed principal -> **REVOKE** (the "just for today" grant disappears on the next run)
# MAGIC * grants to anyone else -> **reported**, never touched
# MAGIC * `external_grants` (system catalog) -> additive only
# MAGIC
# MAGIC `dry_run=true` prints the plan only.

# COMMAND ----------

# MAGIC %pip install pyyaml -q

# COMMAND ----------

import sys
root = dbutils.widgets.get("bundle_root"); sys.path.append(f"{root}/lib")
import gov_lib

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
matrix = gov_lib.load(f"{root}/governance", "role_matrix.yaml")
scoped = {
    "catalog_grants": {c: g for c, g in matrix["catalog_grants"].items() if c == catalog},
    "schema_grants":  {s: g for s, g in matrix["schema_grants"].items() if s.startswith(catalog + ".")},
}
desired = gov_lib.desired_grants(scoped)
current = gov_lib.current_grants(spark, scoped, gov_lib.declared_securables(gov_lib.load(f"{root}/governance", "catalogs.yaml"), catalog))
to_grant, to_revoke, unmanaged = gov_lib.grant_diff(desired, current)

plan = [("GRANT", *g) for g in sorted(to_grant)] + \
       [("REVOKE" if allow_destructive else "REVOKE NEEDED (report only, allow_destructive=false)", *g) for g in sorted(to_revoke)] + \
       [("REPORT (unmanaged)", *g) for g in sorted(unmanaged)]
display(spark.createDataFrame(plan or [("NO CHANGE", "-", "-", "-", "-")],
                              "action string, securable_type string, securable string, principal string, privilege string"))

# COMMAND ----------

if not dry_run:
    for g in sorted(to_grant):
        spark.sql(gov_lib.grant_sql(g))
    for g in sorted(to_revoke):
        if allow_destructive:
            spark.sql(gov_lib.grant_sql(g, revoke=True))
    if catalog.endswith("_prod"):   # external grants once, with prod
        for e in matrix.get("external_grants", []):
            privs = ", ".join(gov_lib.norm_priv(p) for p in e["privileges"])
            try:
                spark.sql(f"GRANT {privs} ON {e['securable']} TO `{e['principal']}`")
            except Exception as ex:
                print("external grant needs metastore admin:", e["securable"], str(ex)[:120])
print(f"{'DRY RUN - ' if dry_run else ''}granted {len(to_grant)}, "
      f"{'revoked' if allow_destructive else 'revoke needed (not done)'} {len(to_revoke)}, unmanaged reported {len(unmanaged)}")

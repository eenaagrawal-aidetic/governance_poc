# Databricks notebook source
# MAGIC %md
# MAGIC # Point 2 - p5 - Deploy masking / filter UDFs to `<catalog>.gov`
# MAGIC Same file deploys to hxg_dev first, then hxg_prod.

# COMMAND ----------

# MAGIC %pip install pyyaml -q

# COMMAND ----------

import os, sys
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
with open(os.path.join(root, "governance", "udfs.sql"), encoding="utf-8") as f:
    statements = gov_lib.split_sql(f.read().replace("__CATALOG__", catalog))

try:
    allow_destructive = dbutils.widgets.get("allow_destructive").lower() == "true"
except Exception:
    allow_destructive = False
try:
    dry_run = dbutils.widgets.get("dry_run").lower() == "true"
except Exception:
    dry_run = False
live = {r.routine_name: (r.routine_definition or "").strip() for r in spark.sql(
    f"SELECT routine_name, routine_definition FROM {catalog}.information_schema.routines WHERE routine_schema = 'gov'").collect()}
import re as _re
for stmt in statements:
    name = _re.search(r"FUNCTION\s+\S+\.gov\.(\w+)", stmt, flags=_re.I).group(1)
    body = _re.split(r"\bRETURN\b", stmt, maxsplit=1, flags=_re.I)[1].strip()
    if name not in live:
        action = "CREATE"
    elif " ".join(live[name].split()) == " ".join(body.split()):
        action = "NO CHANGE"
    elif allow_destructive:
        action = "REPLACE"
    else:
        action = "DIFFERS, kept (allow_destructive=false)"
    if action in ("CREATE", "REPLACE") and not dry_run:
        spark.sql(stmt if action == "REPLACE" else _re.sub(r"CREATE OR REPLACE FUNCTION", "CREATE FUNCTION", stmt, flags=_re.I))
    print(f"{action:45s} {catalog}.gov.{name}")
# information_schema instead of SHOW USER FUNCTIONS (that fails on serverless: CROSS_CATALOG_SCHEMA_REFERENCE_NOT_SUPPORTED)
display(spark.sql(f"""SELECT routine_name, comment, created FROM {catalog}.information_schema.routines
                       WHERE routine_schema = 'gov' ORDER BY routine_name"""))

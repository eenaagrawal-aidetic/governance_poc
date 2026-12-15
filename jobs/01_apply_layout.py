# Databricks notebook source
# MAGIC %md
# MAGIC # Point 2 - p1 - Apply catalog & schema layout from `governance/catalogs.yaml`
# MAGIC Idempotent: creates what's missing, aligns comments / owner / isolation / bindings, never drops.
# MAGIC Schemas that exist in the catalog but not in YAML are **reported** (drift), not deleted.
# MAGIC
# MAGIC **Fix vs. the first version:** the job's own runtime token may not call `UpdateCatalog`
# MAGIC (`Unauthorized token type db-internal`). Ownership is therefore set with SQL, and isolation +
# MAGIC workspace binding use the `hx-bootstrap` service principal (OAuth, secrets in the scope).
# MAGIC `dry_run=true` changes nothing and prints the plan.

# COMMAND ----------

# MAGIC %pip install pyyaml -q

# COMMAND ----------

import sys
root = dbutils.widgets.get("bundle_root"); sys.path.append(f"{root}/lib")
import gov_lib
from databricks.sdk import WorkspaceClient

def param(name, default):
    try:
        v = dbutils.widgets.get(name)
        return v if v != "" else default
    except Exception:
        return default

catalog = dbutils.widgets.get("catalog")
dry_run = param("dry_run", "false").lower() == "true"
scope   = param("bootstrap_scope", "hx_poc")   # hx-bootstrap (workspace admin) for isolation + binding
cfg = next(c for c in gov_lib.load(f"{root}/governance", "catalogs.yaml")["catalogs"] if c["name"] == catalog)
w = WorkspaceClient()
wid = w.get_workspace_id()
plan = []
print(f"catalog={catalog} dry_run={dry_run} workspace={wid}")

# COMMAND ----------

# 1. Catalog + schemas + comments
live_schemas = {r[0] for r in spark.sql("SHOW CATALOGS").collect()}
if catalog not in live_schemas:
    plan.append(("CREATE CATALOG", catalog))
existing = set() if catalog not in live_schemas else {r[0] for r in spark.sql(f"SHOW SCHEMAS IN {catalog}").collect()}
for s in cfg["schemas"]:
    if s["name"] not in existing:
        plan.append(("CREATE SCHEMA", f"{catalog}.{s['name']}"))

if not dry_run:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog} COMMENT {gov_lib.sql_str(cfg['comment'])}")
    spark.sql(f"COMMENT ON CATALOG {catalog} IS {gov_lib.sql_str(cfg['comment'])}")
    for s in cfg["schemas"]:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{s['name']} COMMENT {gov_lib.sql_str(s['comment'])}")
        spark.sql(f"COMMENT ON SCHEMA {catalog}.{s['name']} IS {gov_lib.sql_str(s['comment'])}")
print(f"{catalog}: {len(cfg['schemas'])} schemas ensured")

# COMMAND ----------

# 2. Owners are groups (SQL works with the job token)
cur_owner = w.catalogs.get(catalog).owner if catalog in live_schemas else None
if cur_owner != cfg["owner"]:
    plan.append(("SET OWNER", f"{catalog}: {cur_owner} -> {cfg['owner']}"))
if not dry_run:
    import time
    # schemas first, catalog last: once the catalog belongs to the group, the deployer acts through its (new)
    # membership of hxg_data_admins, which can take a moment to become effective.
    for s in cfg["schemas"]:
        spark.sql(f"ALTER SCHEMA {catalog}.{s['name']} OWNER TO `{cfg['owner']}`")
    spark.sql(f"ALTER CATALOG {catalog} OWNER TO `{cfg['owner']}`")
    for i in range(20):   # wait until the deployer can still use the catalog through the owner group
        try:
            spark.sql(f"SHOW SCHEMAS IN {catalog}").collect(); break
        except Exception as e:
            print("waiting for group membership to take effect:", str(e)[:90]); time.sleep(15)

# COMMAND ----------

# 3. Isolation + workspace bindings (prod) via hx-bootstrap
def admin_client():
    return WorkspaceClient(host=w.config.host, auth_type="oauth-m2m",
                           client_id=dbutils.secrets.get(scope, "bootstrap-client-id"),
                           client_secret=dbutils.secrets.get(scope, "bootstrap-secret"))

isolation_ok = True
if cfg["isolation_mode"] == "ISOLATED":
    cur = str(w.catalogs.get(catalog).isolation_mode) if catalog in live_schemas else "none"
    want = [{"workspace_id": (wid if b["workspace"] == "current" else int(b["workspace"])),
             "binding_type": b["binding_type"]} for b in cfg["bindings"]]
    if "ISOLATED" not in cur:
        plan.append(("SET ISOLATED + BIND", f"{catalog} -> {[x['workspace_id'] for x in want]}"))
    if not dry_run:
        last_error = None
        for who, client in (("job identity", w), ("hx-bootstrap", None)):
            try:
                c = client or admin_client()
                c.api_client.do("PATCH", f"/api/2.1/unity-catalog/bindings/catalog/{catalog}", body={"add": want})
                c.api_client.do("PATCH", f"/api/2.1/unity-catalog/catalogs/{catalog}", body={"isolation_mode": "ISOLATED"})
                print(f"{catalog} ISOLATED and bound to {[x['workspace_id'] for x in want]} (by {who})")
                last_error = None
                break
            except Exception as e:
                last_error = f"{who}: {str(e)[:160]}"
                print("could not isolate as", last_error)
        isolation_ok = last_error is None

# COMMAND ----------

declared = {s["name"] for s in cfg["schemas"]} | {"information_schema", "default"}
live = {r[0] for r in spark.sql(f"SHOW SCHEMAS IN {catalog}").collect()} if not (dry_run and catalog not in live_schemas) else set()
print("Schemas not in YAML (drift, not deleted):", sorted(live - declared) or "none")
display(spark.createDataFrame(plan or [("NO CHANGE", catalog)], "action string, target string"))
assert isolation_ok, ("Could not set ISOLATED / workspace binding. Make sure hx-bootstrap is workspace admin and a member "
                      "of hxg_data_admins (task 00_apply_identity does this), then re-run.")

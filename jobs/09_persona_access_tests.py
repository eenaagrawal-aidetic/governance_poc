# Databricks notebook source
# MAGIC %md
# MAGIC # Point 2 - p5 - Persona access tests (prod deployment gate)
# MAGIC The deployment gate: each test persona logs in with its own OAuth credentials (created by task
# MAGIC 00_apply_identity and stored in the persona secret scope) and the expected outcome of
# MAGIC each control is asserted. A failure fails the pipeline, so a change that leaks data or breaks access
# MAGIC never stays in prod unnoticed.

# COMMAND ----------

import time
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState

import sys
root    = dbutils.widgets.get("bundle_root"); sys.path.append(f"{root}/lib")
import gov_lib
catalog = dbutils.widgets.get("catalog")

# --- from-scratch dry run: the catalog does not exist yet, so there is nothing to compare against ---
try:
    _dry = dbutils.widgets.get("dry_run").lower() == "true"
except Exception:
    _dry = False
if _dry and catalog not in {r[0] for r in spark.sql("SHOW CATALOGS").collect()}:
    dbutils.notebook.exit(f"DRY RUN: {catalog} does not exist yet - task 01 creates it; this task will then create everything it owns")
scope   = gov_lib.load(f"{root}/governance", "personas.yaml")["persona_secret_scope"]
wh      = dbutils.widgets.get("warehouse_id")
env = next(c["environment"] for c in gov_lib.load(f"{root}/governance", "catalogs.yaml")["catalogs"] if c["name"] == catalog)
if env != "prod":   # by design analysts/scientists/auditors have no access in dev, so persona proofs run on prod
    dbutils.notebook.exit(f"skipped on {catalog} ({env}): personas are granted access in prod only")
host    = WorkspaceClient().config.host

def run_as(persona, sql):
    wc = WorkspaceClient(host=host, auth_type="oauth-m2m",
                         client_id=dbutils.secrets.get(scope, f"{persona}-client-id"),
                         client_secret=dbutils.secrets.get(scope, f"{persona}-secret"))
    r = wc.statement_execution.execute_statement(warehouse_id=wh, statement=sql, wait_timeout="50s")
    while r.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(2); r = wc.statement_execution.get_statement(r.statement_id)
    if r.status.state == StatementState.SUCCEEDED:
        rows = (r.result.data_array or []) if r.result else []
        return "OK", (rows[0][0] if rows and rows[0] else None)
    return "DENIED", (r.status.error.message if r.status.error else str(r.status.state))[:160]

REGIONS = f"SELECT concat_ws(',', sort_array(collect_set(region))) FROM {catalog}.customer.members"
PII     = f"SELECT concat_ws('|', first_name, email) FROM {catalog}.customer.members ORDER BY member_id LIMIT 1"
PHI     = f"SELECT diagnosis_code FROM {catalog}.clinical.encounters ORDER BY encounter_id LIMIT 1"
GOLD    = f"SELECT concat_ws(',', sort_array(collect_set(region))) FROM {catalog}.analytics.encounter_kpis_monthly"
BRONZE  = f"SELECT count(*) FROM {catalog}.raw.members_raw"
AUDIT   = "SELECT count(*) FROM system.access.audit WHERE event_date >= current_date() - 1"

TESTS = [  # (control, persona, sql, predicate on (status, value))
    ("EU analyst: EU rows only",         "hxg-sp-analyst-eu",     REGIONS, lambda s, v: s == "OK" and v == "EU"),
    ("US analyst: US rows only",         "hxg-sp-analyst-us",     REGIONS, lambda s, v: s == "OK" and v == "US"),
    ("BR coordinator: BR rows only",     "hxg-sp-care-coord-br",  REGIONS, lambda s, v: s == "OK" and v == "BR"),
    ("EU analyst: PII masked",           "hxg-sp-analyst-eu",     PII,     lambda s, v: s == "OK" and "[REDACTED]" in v and "****@" in v),
    ("BR coordinator: PII clear",        "hxg-sp-care-coord-br",  PII,     lambda s, v: s == "OK" and "[REDACTED]" not in v),
    ("US analyst: PHI masked",           "hxg-sp-analyst-us",     PHI,     lambda s, v: s == "OK" and v == "[PHI]"),
    ("US clinician: PHI clear",          "hxg-sp-clinician-us",   PHI,     lambda s, v: s == "OK" and v != "[PHI]"),
    ("Data scientist: all gold regions", "hxg-sp-data-scientist", GOLD,    lambda s, v: s == "OK" and v == "BR,EU,US"),
    ("Data scientist: no silver",        "hxg-sp-data-scientist", PII,     lambda s, v: s == "DENIED"),
    ("Analyst: no bronze",               "hxg-sp-analyst-eu",     BRONZE,  lambda s, v: s == "DENIED"),
    ("Auditor: reads audit log",         "hxg-sp-auditor",        AUDIT,   lambda s, v: s == "OK"),
    ("Analyst: no audit log",            "hxg-sp-analyst-eu",     AUDIT,   lambda s, v: s == "DENIED"),
    ("ETL: exempt from masks",           "hxg-sp-etl",            PII,     lambda s, v: s == "OK" and "[REDACTED]" not in v),
    ("Auditor: no member data",          "hxg-sp-auditor",        PII,     lambda s, v: s == "DENIED"),
    ("BR coordinator: PHI masked",       "hxg-sp-care-coord-br",  PHI,     lambda s, v: s == "OK" and v == "[PHI]"),
]
# Reading system tables needs a one-time grant by a METASTORE ADMIN (role_matrix.yaml external_grants).
# If that grant is not in place yet, the auditor test is reported as PENDING instead of failing the deploy.
PENDING_IF_DENIED = {"Auditor: reads audit log"}

results, failed = [], 0
for control, persona, sql, ok in TESTS:
    status, value = run_as(persona, sql)
    passed = bool(ok(status, value))
    if not passed and control in PENDING_IF_DENIED and status == "DENIED":
        results.append((control, persona, status, str(value)[:80], "PENDING (metastore admin grant)")); continue
    failed += not passed
    results.append((control, persona, status, str(value)[:80], "PASS" if passed else "FAIL"))

display(spark.createDataFrame(results, "control string, persona string, status string, value string, result string"))
assert failed == 0, f"{failed}/{len(TESTS)} access controls failed"
n_pass = sum(1 for r in results if r[4] == "PASS")
print(f"{n_pass}/{len(TESTS)} access controls passed on {catalog}; pending: {[r[0] for r in results if r[4].startswith('PENDING')] or 'none'}")
dbutils.notebook.exit(f"{n_pass}/{len(TESTS)} PASS")

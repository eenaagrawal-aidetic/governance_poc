"""Shared logic for the Point 2 governance jobs AND the offline CI validator.

Pure Python at import time (no Databricks imports) so CI can import it without a cluster.
Functions that need Spark take `spark` as an argument.
"""
import os
import re

import yaml

MANAGED_PRINCIPAL_PREFIX = "hxg_"
MANAGED_BUILTINS = {"account users"}
SYSTEM_TAG_PREFIXES = ("class.", "ai.", "system.")   # Databricks-managed tag policies, never in our YAML


# ---------------------------------------------------------------- loading
def load(gov_dir, name):
    with open(os.path.join(gov_dir, name), encoding="utf-8") as f:
        return yaml.safe_load(f)


def norm_priv(p):
    """'USE_SCHEMA' / 'use schema' -> 'USE SCHEMA'."""
    return p.replace("_", " ").upper().strip()


def is_managed(principal):
    return principal.startswith(MANAGED_PRINCIPAL_PREFIX) or principal in MANAGED_BUILTINS


# ---------------------------------------------------------------- SQL helpers
def q(name):
    """Backtick-quote a principal."""
    return f"`{name}`"


def sql_str(s):
    return "'" + str(s).replace("'", "''") + "'"


def split_sql(text):
    text = re.sub(r"--[^\n]*", "", text)
    return [s.strip() for s in text.split(";") if s.strip()]


def udf_names(sql_text):
    return set(re.findall(r"FUNCTION\s+__CATALOG__\.gov\.(\w+)", sql_text, flags=re.I))


# ---------------------------------------------------------------- ABAC
def render_policy(p, catalog):
    fn = f"{catalog}.gov.{p['function']}"
    head = f"CREATE OR REPLACE POLICY {p['name']} ON CATALOG {catalog}\nCOMMENT {sql_str(p.get('comment', ''))}\n"
    who = "TO " + ", ".join(q(x) for x in p["to"])
    if p.get("except"):
        who += " EXCEPT " + ", ".join(q(x) for x in p["except"])
    when = f"\nWHEN {p['when']}" if p.get("when") else ""
    if p["type"] == "column_mask":
        return f"{head}COLUMN MASK {fn}\n{who}\nFOR TABLES{when}\nMATCH COLUMNS ({p['match']}) AS c\nON COLUMN c"
    if p["type"] == "row_filter":
        if not p.get("match"):   # table-level filter (e.g. quarantine): no column arguments
            return f"{head}ROW FILTER {fn}\n{who}\nFOR TABLES{when}"
        args = ["r"] + [sql_str(c) for c in p.get("using_constants", [])]
        return f"{head}ROW FILTER {fn}\n{who}\nFOR TABLES{when}\nMATCH COLUMNS ({p['match']}) AS r\nUSING COLUMNS ({', '.join(args)})"
    raise ValueError(f"unknown policy type {p['type']}")


def policy_differences(desired, live):
    """Compare a YAML policy with the live policy JSON (GET /api/2.1/unity-catalog/policies). [] = identical."""
    diffs = []
    fn = (live.get("column_mask") or live.get("row_filter") or {}).get("function_name", "")
    if not fn.endswith("." + desired["function"]):
        diffs.append(f"function {fn}")
    if sorted(desired["to"]) != sorted(live.get("to_principals") or []):
        diffs.append(f"TO {live.get('to_principals')}")
    if sorted(desired.get("except") or []) != sorted(live.get("except_principals") or []):
        diffs.append(f"EXCEPT {live.get('except_principals')}")
    if (desired.get("when") or None) != (live.get("when_condition") or None):
        diffs.append(f"WHEN {live.get('when_condition')!r}")
    return diffs

# ---------------------------------------------------------------- GRANTS
def desired_grants(matrix, catalogs_present=None):
    """-> set of (securable_type, securable_name, principal, privilege)."""
    out = set()
    for cat, grants in matrix.get("catalog_grants", {}).items():
        if catalogs_present is not None and cat not in catalogs_present:
            continue
        for principal, privs in grants.items():
            out |= {("CATALOG", cat, principal, norm_priv(p)) for p in privs}
    for sch, grants in matrix.get("schema_grants", {}).items():
        if catalogs_present is not None and sch.split(".")[0] not in catalogs_present:
            continue
        for principal, privs in grants.items():
            out |= {("SCHEMA", sch, principal, norm_priv(p)) for p in privs}
    return out


def declared_securables(catalogs_cfg, catalog):
    """The catalog and EVERY schema declared for it in catalogs.yaml - all of them are checked for grants,
    not only the ones that have entries in the role matrix (a manual grant on any of them is drift)."""
    cfg = next(c for c in catalogs_cfg["catalogs"] if c["name"] == catalog)
    return [("CATALOG", catalog)] + [("SCHEMA", f"{catalog}.{s['name']}") for s in cfg["schemas"]]

def current_grants(spark, matrix, extra_securables=()):
    """Direct (non-inherited) grants on every catalog/schema named in the matrix (+ extra_securables)."""
    out = set()
    securables = [("CATALOG", c) for c in matrix.get("catalog_grants", {})] + \
                 [("SCHEMA", s) for s in matrix.get("schema_grants", {})]
    securables = list(dict.fromkeys(securables + list(extra_securables)))
    for kind, name in securables:
        try:
            rows = spark.sql(f"SHOW GRANTS ON {kind} {name}").collect()
        except Exception:
            continue  # securable doesn't exist yet (layout creates it)
        for r in rows:
            d = r.asDict()
            obj_type = (d.get("ObjectType") or "").upper()
            obj_key = d.get("ObjectKey") or ""
            if obj_type != kind or obj_key.strip("`") != name:
                continue  # inherited / child grants
            out.add((kind, name, d["Principal"], norm_priv(d["ActionType"])))
    return out


def grant_diff(desired, current):
    """-> (to_grant, to_revoke_managed, unmanaged_extra)"""
    to_grant = desired - current
    extra = current - desired
    to_revoke = {g for g in extra if is_managed(g[2]) and g[3] != "OWN"}
    unmanaged = {g for g in extra if not is_managed(g[2]) and g[3] != "OWN"}
    return to_grant, to_revoke, unmanaged


def grant_sql(g, revoke=False):
    kind, name, principal, priv = g
    verb, prep = ("REVOKE", "FROM") if revoke else ("GRANT", "TO")
    return f"{verb} {priv} ON {kind} {name} {prep} {q(principal)}"

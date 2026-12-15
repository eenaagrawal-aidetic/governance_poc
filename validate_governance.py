#!/usr/bin/env python3
"""Offline policy-as-code checks for the governance YAML. Runs in CI on every PR.

Usage:  python validate_governance.py [--render build/]

Fails (exit 1) on any ERROR. With --render, also writes:
  build/abac_policies_<catalog>.sql   exact SQL the job will run   (reviewers read this in the PR)
  build/role_matrix.md                human-readable role matrix   (pasted into the deck / wiki)
"""
import argparse
import csv
import os
import re
import sys
from collections import defaultdict

ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(ROOT, "lib"))
import gov_lib  # noqa: E402

GOV = os.path.join(ROOT, "governance")
VALID_PRIVS = {
    "catalog": {"BROWSE", "USE CATALOG", "CREATE SCHEMA", "ALL PRIVILEGES", "MANAGE", "APPLY TAG",
                "SELECT", "MODIFY", "EXECUTE", "READ VOLUME", "WRITE VOLUME", "CREATE TABLE", "CREATE FUNCTION",
                "USE SCHEMA"},
    "schema": {"USE SCHEMA", "SELECT", "MODIFY", "CREATE TABLE", "CREATE FUNCTION", "CREATE VOLUME",
               "CREATE MODEL", "EXECUTE", "READ VOLUME", "WRITE VOLUME", "APPLY TAG", "MANAGE",
               "ALL PRIVILEGES", "BROWSE", "REFRESH", "CREATE MATERIALIZED VIEW"},
}
WRITE_PRIVS = {"MODIFY", "CREATE TABLE", "ALL PRIVILEGES", "MANAGE", "CREATE FUNCTION", "CREATE SCHEMA"}
BUILTIN_PRINCIPALS = {"account users", "users"}

errors, warnings = [], []
err = errors.append
warn = warnings.append


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--render", metavar="DIR")
    args = ap.parse_args()

    catalogs = gov_lib.load(GOV, "catalogs.yaml")["catalogs"]
    personas = gov_lib.load(GOV, "personas.yaml")
    matrix   = gov_lib.load(GOV, "role_matrix.yaml")
    tags     = gov_lib.load(GOV, "governed_tags.yaml")["governed_tags"]
    rules    = gov_lib.load(GOV, "classification_rules.yaml")
    policies = gov_lib.load(GOV, "abac_policies.yaml")
    with open(os.path.join(GOV, "udfs.sql"), encoding="utf-8") as f:
        udfs = gov_lib.udf_names(f.read())

    groups = {g["name"]: g for g in personas["groups"]}
    principals = set(groups) | BUILTIN_PRINCIPALS
    cat_env = {c["name"]: c["environment"] for c in catalogs}
    schemas = {f"{c['name']}.{s['name']}" for c in catalogs for s in c["schemas"]}
    tag_values = {t["key"]: set(t["values"]) for t in tags}

    # ---- identity ----------------------------------------------------------
    if personas["identity_source"] not in ("entra", "csv"):
        err("personas.identity_source must be 'entra' (Azure Entra ID) or 'csv' (no-IdP fallback)")
    seen_idp = {}
    for g in personas["groups"]:
        ig = g.get("idp_group")
        if ig:
            if ig in seen_idp:
                err(f"Entra group {ig} mapped to both {seen_idp[ig]} and {g['name']}")
            seen_idp[ig] = g["name"]
            if ig.startswith("hxg_"):
                err(f"Entra group {ig} must not use the hxg_ prefix (it would collide with the Databricks group names)")
    for g in groups.values():
        if not g["name"].startswith("hxg_"):
            err(f"group {g['name']}: must use the hxg_ prefix")
        if g["kind"] not in ("role", "attribute"):
            err(f"group {g['name']}: kind must be role|attribute")
        if g["kind"] == "attribute" and not g.get("idp_group"):
            warn(f"attribute group {g['name']}: no idp_group mapping (clearances should come from HR/IdP)")
    for sp in personas["service_principals"]:
        for g in sp["groups"]:
            if g not in groups:
                err(f"service principal {sp['name']}: unknown group {g}")

    # ---- IdP export fallback (csv mode) ---------------------------------------
    idp_names = {g["idp_group"] for g in groups.values() if g.get("idp_group")}
    with open(os.path.join(GOV, "hr_directory.csv"), encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if row["status"] not in ("active", "terminated"):
                err(f"hr_directory: {row['email']} has invalid status {row['status']}")
            for ig in filter(None, row["idp_groups"].split(";")):
                if ig not in idp_names:
                    err(f"hr_directory: {row['email']} is in IdP group {ig} that maps to no hxg_ group")

    # ---- catalogs ----------------------------------------------------------
    for c in catalogs:
        if c["owner"] not in groups:
            err(f"catalog {c['name']}: owner {c['owner']} is not a declared group (owners must be groups)")
        if c["environment"] == "prod" and c["isolation_mode"] != "ISOLATED":
            err(f"catalog {c['name']}: prod catalogs must be ISOLATED")
        for k, v in (c.get("tags") or {}).items():
            check_tag(f"catalog {c['name']}", k, v, tag_values)
        for s in c["schemas"]:
            if not s.get("comment"):
                err(f"schema {c['name']}.{s['name']}: comment is mandatory (discoverability)")
            for k, v in (s.get("tags") or {}).items():
                check_tag(f"schema {c['name']}.{s['name']}", k, v, tag_values)

    # ---- grants ------------------------------------------------------------
    def check_grants(kind, securable, grants, env):
        for principal, privs in grants.items():
            if "@" in principal:
                err(f"{kind} {securable}: grant to individual user {principal} - grant to groups only")
            elif principal not in principals:
                err(f"{kind} {securable}: unknown principal {principal}")
            privs = [gov_lib.norm_priv(p) for p in privs]
            for p in privs:
                if p not in VALID_PRIVS[kind]:
                    err(f"{kind} {securable}: invalid privilege {p}")
            if env == "prod" and set(privs) & WRITE_PRIVS:
                g = groups.get(principal, {})
                if not g.get("can_write_prod"):
                    err(f"{kind} {securable}: {principal} gets write privilege {sorted(set(privs) & WRITE_PRIVS)} "
                        f"in prod but is not flagged can_write_prod")

    for cat, grants in matrix["catalog_grants"].items():
        if cat not in cat_env:
            err(f"catalog_grants: unknown catalog {cat}")
            continue
        check_grants("catalog", cat, grants, cat_env[cat])
    for sch, grants in matrix["schema_grants"].items():
        if sch not in schemas:
            err(f"schema_grants: unknown schema {sch}")
            continue
        check_grants("schema", sch, grants, cat_env[sch.split('.')[0]])

    # every group that has schema grants in a catalog also needs USE CATALOG there
    for sch, grants in matrix["schema_grants"].items():
        cat = sch.split(".")[0]
        cg = matrix["catalog_grants"].get(cat, {})
        for principal in grants:
            if not ({"USE CATALOG", "ALL PRIVILEGES"} & {gov_lib.norm_priv(p) for p in cg.get(principal, [])}):
                err(f"{principal} has grants on {sch} but no USE CATALOG on {cat} (the grant would be useless)")

    # ---- tags & classification --------------------------------------------
    for r in rules["column_rules"]:
        check_tag(f"classification rule {r['columns']}", r["tag"], r["value"], tag_values)
    seen_cols = defaultdict(list)
    for r in rules["column_rules"]:
        for col in r["columns"]:
            seen_cols[col.lower()].append(r["tag"])
    for col, t in seen_cols.items():
        if len(t) > 1:
            err(f"column name {col} matched by several rules {t}")
    for o in rules.get("overrides") or []:
        if o.get("value") is not None:
            check_tag(f"override {o['table']}.{o['column']}", o["tag"], o["value"], tag_values)

    # ---- ABAC policies -----------------------------------------------------
    prefix = policies["managed_prefix"]
    names = set()
    mask_targets = defaultdict(list)
    rf_groups = []
    for p in policies["policies"]:
        n = p["name"]
        if n in names:
            err(f"policy {n}: duplicate name")
        names.add(n)
        if not n.startswith(prefix):
            err(f"policy {n}: must start with managed prefix {prefix}")
        if p["function"] not in udfs:
            err(f"policy {n}: function {p['function']} not defined in governance/udfs.sql")
        for pr in p["to"] + p.get("except", []):
            if pr not in principals:
                err(f"policy {n}: unknown principal {pr}")
        for key, val in _tag_refs(p.get("match", "")) + _tag_refs(p.get("when", "")):
            if key not in tag_values:
                err(f"policy {n}: references non-governed tag '{key}' (ABAC only matches governed tags)")
            elif val is not None and val not in tag_values[key]:
                err(f"policy {n}: tag value {key}={val} not allowed by governed_tags.yaml")
        if p["type"] == "column_mask":
            if "hxg_etl_service" not in p.get("except", []):
                err(f"policy {n}: masks must EXCEPT hxg_etl_service, or pipelines would write masked data")
            if not p.get("match"):
                err(f"policy {n}: a column mask needs a match expression")
            for key, val in _tag_refs(p["match"]):
                mask_targets[(key, val)].append(n)
        elif p["type"] == "row_filter":
            rf_groups.append((n, set(p["to"]), (p.get("when") or "").strip()))
        else:
            err(f"policy {n}: type must be column_mask|row_filter")

    # one mask per column: the same tag value must not be claimed by two mask policies
    for target, pols in mask_targets.items():
        if len(pols) > 1:
            err(f"tag {target} is matched by several column masks {pols} -> conflicting masks at query time")
    # mask on whole key (has_tag('phi')) overlapping a value-level mask on same key
    for (k, v), pols in mask_targets.items():
        if v is None:
            for (k2, v2), pols2 in mask_targets.items():
                if k2 == k and v2 is not None:
                    err(f"has_tag('{k}') mask {pols} overlaps value mask {pols2}")

    # row-filter TO groups must never be combined in one identity (query would fail)
    # Two filters can both reach a persona only if their WHEN conditions exclude each other
    # (e.g. region filter: NOT acquisition / quarantine: acquisition) - otherwise one table gets two filters.
    def exclusive(w1, w2):
        n = lambda w: " ".join(w.split())
        return bool(w1 and w2) and (n(w1) == "NOT " + n(w2) or n(w2) == "NOT " + n(w1))
    for sp in personas["service_principals"]:
        reach = set(sp["groups"]) | {"account users"}
        exempt = {n for pol in policies["policies"] if pol["type"] == "row_filter"
                  for n in [pol["name"]] if set(pol.get("except", [])) & set(sp["groups"])}
        hits = [(n, w) for n, g, w in rf_groups if g & reach and n not in exempt]
        for i in range(len(hits)):
            for j in range(i + 1, len(hits)):
                if not exclusive(hits[i][1], hits[j][1]):
                    err(f"persona {sp['name']} is hit by row filters {hits[i][0]} and {hits[j][0]} on the same tables "
                        f"-> queries will error (give them mutually exclusive WHEN conditions)")

    # ---- report --------------------------------------------------------------
    for w in warnings:
        print("WARN ", w)
    for e in errors:
        print("ERROR", e)
    print(f"\n{len(errors)} error(s), {len(warnings)} warning(s)")

    if args.render and not errors:
        render(args.render, catalogs, matrix, policies)
    sys.exit(1 if errors else 0)


def check_tag(where, key, value, tag_values):
    if key not in tag_values:
        err(f"{where}: tag '{key}' is not a governed tag")
    elif value not in tag_values[key]:
        err(f"{where}: value '{value}' not allowed for tag '{key}' {sorted(tag_values[key])}")


def _tag_refs(expr):
    out = [(k, v) for k, v in re.findall(r"has_tag_value\('([^']+)',\s*'([^']+)'\)", expr)]
    out += [(k, None) for k in re.findall(r"has_tag\('([^']+)'\)", expr)]
    return out


def render(out_dir, catalogs, matrix, policies):
    os.makedirs(out_dir, exist_ok=True)
    for c in catalogs:
        path = os.path.join(out_dir, f"abac_policies_{c['name']}.sql")
        with open(path, "w", encoding="utf-8") as f:
            for p in policies["policies"]:
                f.write(gov_lib.render_policy(p, c["name"]) + ";\n\n")
        print("rendered", path)

    cols = ["catalog"] + sorted({s.split(".")[1] for s in matrix["schema_grants"]})
    principals = sorted({p for g in list(matrix["catalog_grants"].values()) + list(matrix["schema_grants"].values()) for p in g})
    lines = []
    for cat in matrix["catalog_grants"]:
        lines.append(f"\n### {cat}\n\n| group | " + " | ".join(cols) + " |\n|" + "---|" * (len(cols) + 1))
        for pr in principals:
            row = [", ".join(matrix["catalog_grants"][cat].get(pr, [])) or "-"]
            for sch in cols[1:]:
                row.append(", ".join(matrix["schema_grants"].get(f"{cat}.{sch}", {}).get(pr, [])) or "-")
            if any(x != "-" for x in row):
                lines.append(f"| {pr} | " + " | ".join(row) + " |")
    path = os.path.join(out_dir, "role_matrix.md")
    with open(path, "w", encoding="utf-8") as f:
        f.write("# Role matrix (generated from governance/role_matrix.yaml - do not edit)\n" + "\n".join(lines) + "\n")
    print("rendered", path)


if __name__ == "__main__":
    main()

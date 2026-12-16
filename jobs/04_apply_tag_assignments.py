# Databricks notebook source
# MAGIC %md
# MAGIC # Point 2 - p3 - Tag assignments: catalog/schema tags + rule-based column tags
# MAGIC Safe to run after every pipeline: only sets what the rules say must exist (self-healing).
# MAGIC Overrides with `value: null` remove a tag that must never be on that column (e.g. inherited onto de-identified gold).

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
GOV = f"{root}/governance"
cat_cfg = next(c for c in gov_lib.load(GOV, "catalogs.yaml")["catalogs"] if c["name"] == catalog)
rules = gov_lib.load(GOV, "classification_rules.yaml")

def clause(tags):
    return ", ".join("'%s' = '%s'" % (k, v) for k, v in tags.items())

def run(sql):
    if dry_run:
        print("plan:", sql)
    else:
        spark.sql(sql)

if cat_cfg.get("tags"):
    run(f"ALTER CATALOG {catalog} SET TAGS ({clause(cat_cfg['tags'])})")
for s in cat_cfg["schemas"]:
    if s.get("tags"):
        run(f"ALTER SCHEMA {catalog}.{s['name']} SET TAGS ({clause(s['tags'])})")
print("catalog/schema tags applied" + (" (dry run)" if dry_run else ""))

# COMMAND ----------

rule_by_col = {c.lower(): (r["tag"], r["value"]) for r in rules["column_rules"] for c in r["columns"]}
overrides = {(o["table"], o["column"].lower(), o["tag"]): o for o in (rules.get("overrides") or [])}
schemas = ",".join(f"'{s}'" for s in rules["in_scope_schemas"])
cols = spark.sql(f"""SELECT c.table_schema, c.table_name, c.column_name
                     FROM {catalog}.information_schema.columns c
                     JOIN {catalog}.information_schema.tables t
                       ON t.table_schema = c.table_schema AND t.table_name = c.table_name
                     WHERE c.table_schema IN ({schemas}) AND t.table_type IN ('MANAGED', 'EXTERNAL')""").collect()
existing = {(r.schema_name, r.table_name, r.column_name.lower(), r.tag_name): r.tag_value
            for r in spark.sql(f"SELECT * FROM {catalog}.information_schema.column_tags").collect()}

applied = skipped = removed = 0
kept = []
GOVERNED_COLUMN_TAGS = tuple({r["tag"] for r in rules["column_rules"]})   # hxg_pii, hxg_phi, hxg_geo_region
for c in cols:
    tbl, col = f"{c.table_schema}.{c.table_name}", c.column_name.lower()
    # overrides: value null = this tag must NOT be on the column
    for (o_tbl, o_col, o_tag), o in overrides.items():
        if (o_tbl, o_col) == (tbl, col) and o.get("value") is None and (c.table_schema, c.table_name, col, o_tag) in existing:
            if allow_destructive:
                run(f"ALTER TABLE {catalog}.{tbl} ALTER COLUMN `{c.column_name}` UNSET TAGS ('{o_tag}')"); removed += 1
            else:
                kept.append((tbl, c.column_name, f"forbidden tag {o_tag} present - not removed (allow_destructive=false)"))
    if col not in rule_by_col:
        continue
    tag, val = rule_by_col[col]
    if (tbl, col, tag) in overrides:
        o = overrides[(tbl, col, tag)]
        if o.get("value") is None:
            continue
        val = o["value"]
    if existing.get((c.table_schema, c.table_name, col, tag)) == val:
        skipped += 1; continue
    other = {k: v for (sc, tb, cl, k), v in existing.items()
             if (sc, tb, cl) == (c.table_schema, c.table_name, col) and k in GOVERNED_COLUMN_TAGS}
    if other and not allow_destructive:   # never overwrite a different governed tag (e.g. a steward's decision)
        kept.append((tbl, c.column_name, f"rule wants {tag}={val}, column has {other} - kept")); continue
    run(f"ALTER TABLE {catalog}.{tbl} ALTER COLUMN `{c.column_name}` SET TAGS ('{tag}' = '{val}')")
    applied += 1
print(f"column tags: {applied} applied, {skipped} already correct, {removed} forbidden tags removed, {len(kept)} left as they are ({catalog})")
if kept:
    display(spark.createDataFrame(kept, "table string, column string, note string"))

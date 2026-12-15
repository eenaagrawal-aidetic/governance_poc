# Databricks notebook source
# MAGIC %md
# MAGIC # Point 2 - p3 - Governed tag taxonomy from `governance/governed_tags.yaml`
# MAGIC * upserts each tag policy (key + allowed values)
# MAGIC * restricts who may ASSIGN sensitive tags (`assigners`, tag policy rule set) - replaces the manual UI step
# MAGIC * reports tag policies in the account that are not in the YAML (Databricks system tags `class.*`, `ai.*`, `system.*` are ignored)

# COMMAND ----------

# MAGIC %pip install pyyaml -q

# COMMAND ----------

import sys
root = dbutils.widgets.get("bundle_root"); sys.path.append(f"{root}/lib")
import gov_lib
from databricks.sdk import WorkspaceClient
w = WorkspaceClient()
tags = gov_lib.load(f"{root}/governance", "governed_tags.yaml")["governed_tags"]
try:
    dry_run = dbutils.widgets.get("dry_run").lower() == "true"
except Exception:
    dry_run = False

def set_assigners(key, groups):
    tp = w.api_client.do("GET", f"/api/2.1/tag-policies/{key}")
    name = f"accounts/{tp['account_id']}/tagPolicies/{tp['id']}/ruleSets/default"
    rs = w.api_client.do("GET", "/api/2.0/preview/accounts/access-control/rule-sets", query={"name": name, "etag": ""})
    rules = rs.get("grant_rules", [])
    current = next((r for r in rules if r["role"] == "roles/tagPolicy.assigner"), None)
    wanted = [f"groups/{g}" for g in groups]
    if current and all(p in current.get("principals", []) for p in wanted):
        return "already set"
    rules = [r for r in rules if r["role"] != "roles/tagPolicy.assigner"]
    rules.append({"role": "roles/tagPolicy.assigner",   # additive: keep existing assigners, add ours
                  "principals": sorted(set((current or {}).get("principals", [])) | set(wanted))})
    w.api_client.do("PUT", "/api/2.0/preview/accounts/access-control/rule-sets",
                    body={"name": name, "rule_set": {"name": name, "grant_rules": rules, "etag": rs["etag"]}})

rows = []
for t in tags:
    body = {"tag_key": t["key"], "description": t["description"], "values": [{"name": v} for v in t["values"]]}
    action = "plan: upsert"
    if not dry_run:
        try:
            w.api_client.do("POST", "/api/2.1/tag-policies", body=body); action = "created"
        except Exception as e:
            if "exist" not in str(e).lower():
                raise
            live = w.api_client.do("GET", f"/api/2.1/tag-policies/{t['key']}")
            have = [v["name"] for v in live.get("values", [])]
            missing = [v for v in t["values"] if v not in have]   # additive: never removes an allowed value
            if missing:
                w.api_client.do("PATCH", f"/api/2.1/tag-policies/{t['key']}", query={"update_mask": "values"},
                                body={"tag_key": t["key"], "values": [{"name": v} for v in have + missing]})
                action = f"added values {missing}"
            else:
                action = "exists, no change"
    assign = "-"
    if t.get("assigners"):
        assign = ", ".join(t["assigners"])
        if not dry_run:
            try:
                set_assigners(t["key"], t["assigners"])
            except Exception as e:
                assign += f" (NOT applied: {str(e)[:80]})"
    rows.append((t["key"], action, ", ".join(t["values"]), assign))
display(spark.createDataFrame(rows, "tag string, action string, allowed_values string, assigners string"))

# COMMAND ----------

live = {p["tag_key"] for p in w.api_client.do("GET", "/api/2.1/tag-policies").get("tag_policies", [])}
extra = sorted(k for k in live - {t["key"] for t in tags} if not k.startswith(gov_lib.SYSTEM_TAG_PREFIXES))
print("Governed tags in account but not in YAML (excluding Databricks system tags):", extra or "none")

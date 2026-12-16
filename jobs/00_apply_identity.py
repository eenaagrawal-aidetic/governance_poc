# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Identity — groups, personas and Entra ID groups, created from `governance/personas.yaml`
# MAGIC
# MAGIC Runs first in every deploy, so owners and grants always have groups to point at. Everything is **created if
# MAGIC missing** and left alone if it already exists:
# MAGIC
# MAGIC | Step | Creates |
# MAGIC |---|---|
# MAGIC | A. Groups | every `hxg_*` account group, assigned to this workspace; role groups get workspace + SQL entitlements |
# MAGIC | B. Stewards | the deployer (a person, or the CI/CD service principal) and bootstrap become members of the owner group `hxg_data_admins` |
# MAGIC | C. SCIM from Entra ID | each Entra group (`idp_group`) is **nested** inside its `hxg_*` group and **assigned** to this workspace. People and their membership stay in Entra |
# MAGIC | D. Personas | each test identity (service principal) with its own OAuth secret in scope `hxg_personas`, its groups, entitlements and warehouse access |
# MAGIC
# MAGIC Account-level calls use the bootstrap service principal (account admin, the one-time prerequisite).
# MAGIC With `dry_run = true` it only prints the plan.

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import sys, csv, time
root = dbutils.widgets.get("bundle_root"); sys.path.append(f"{root}/lib")
import gov_lib
from databricks.sdk import AccountClient, WorkspaceClient
from databricks.sdk.service import iam, sql as dbsql

def param(name, default):
    try:
        v = dbutils.widgets.get(name)
        return v if v != "" else default
    except Exception:
        return default

personas  = gov_lib.load(f"{root}/governance", "personas.yaml")
dry_run   = param("dry_run", "false").lower() == "true"
boot      = param("bootstrap_scope", "helix_poc")
wh        = param("warehouse_id", "")
p_scope   = personas["persona_secret_scope"]

w   = WorkspaceClient()
WID = w.get_workspace_id()
a   = AccountClient(host=param("account_host", "https://accounts.azuredatabricks.net"),
                    account_id=param("account_id", ""), auth_type="oauth-m2m",
                    client_id=dbutils.secrets.get(boot, "bootstrap-client-id"),
                    client_secret=dbutils.secrets.get(boot, "bootstrap-secret"))
PATCH = [iam.PatchSchema.URN_IETF_PARAMS_SCIM_API_MESSAGES_2_0_PATCH_OP]
first = lambda it: next(iter(it), None)
plan = []   # (step, action, target, detail)

def act(step, action, target, detail, fn):
    """Record the action; run it unless dry_run. NO CHANGE entries are only recorded."""
    plan.append((step, action, target, detail))
    if fn and not dry_run:
        return fn()

def acct_group(name):
    return first(a.groups.list(filter=f'displayName eq "{name}"'))

def members_of(group_id):
    return {m.value for m in (a.groups.get(group_id).members or [])}

def add_member(group, principal_id):
    a.groups.patch(id=group.id, schemas=PATCH,
                   operations=[iam.Patch(op=iam.PatchOp.ADD, value={"members": [{"value": principal_id}]})])

def assigned_ids():
    return {str(x.principal.principal_id) for x in a.workspace_assignment.list(workspace_id=WID) if x.principal}

def assign(principal_id, admin=False):
    a.workspace_assignment.update(workspace_id=WID, principal_id=int(principal_id),
        permissions=[iam.WorkspacePermission.ADMIN if admin else iam.WorkspacePermission.USER])

def wait(check, what, timeout=300):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            v = check()
            if v:
                return v
        except Exception:
            pass
        time.sleep(15)
    print("  gave up waiting for", what)

print(f"workspace={WID} | dry_run={dry_run} | identity_source={personas['identity_source']} | persona scope={p_scope}")
in_ws = assigned_ids()

# COMMAND ----------

# DBTITLE 1,A. Account groups (hxg_*) assigned to this workspace, with entitlements
groups = {}
for g in personas["groups"]:
    grp = acct_group(g["name"])
    if grp is None:
        grp = act("A groups", "CREATE GROUP", g["name"], g["description"], lambda n=g["name"]: a.groups.create(display_name=n))
    else:
        plan.append(("A groups", "NO CHANGE", g["name"], "exists"))
    groups[g["name"]] = grp
    if grp is not None and str(grp.id) not in in_ws:
        act("A groups", "ASSIGN TO WORKSPACE", g["name"], "USER", lambda i=grp.id: assign(i))

def set_entitlements(name):
    ws_g = first(w.groups.list(filter=f'displayName eq "{name}"'))
    if not ws_g:
        return False
    have = {e.value for e in (w.groups.get(ws_g.id).entitlements or [])}
    if {"workspace-access", "databricks-sql-access"} <= have:
        return "already"
    w.groups.patch(id=ws_g.id, schemas=PATCH, operations=[iam.Patch(op=iam.PatchOp.ADD, path="entitlements",
                   value=[{"value": "workspace-access"}, {"value": "databricks-sql-access"}])])
    return "set"

for g in personas["groups"]:
    if g["kind"] != "role":
        continue   # clearance groups only change what you see unmasked; they don't log in
    if dry_run:
        plan.append(("A groups", "ENSURE ENTITLEMENTS", g["name"], "workspace-access, databricks-sql-access")); continue
    r = wait(lambda n=g["name"]: set_entitlements(n), f"{g['name']} visible in workspace")
    plan.append(("A groups", "ENTITLEMENTS " + (r or "NOT SET").upper(), g["name"], "workspace-access, databricks-sql-access"))

# COMMAND ----------

# DBTITLE 1,B. Stewards: deployer + bootstrap in the owner group
admins = groups.get("hxg_data_admins")
boot_app = dbutils.secrets.get(boot, "bootstrap-client-id")
me = w.current_user.me()
for who in personas.get("admin_members", []):
    if who == "deployer":
        is_sp = bool(getattr(me, "user_name", "") and "@" not in me.user_name)
        pr = first(a.service_principals.list(filter=f'applicationId eq "{me.user_name}"')) if is_sp else \
             first(a.users.list(filter=f'userName eq "{me.user_name}"'))
        label = f"deployer ({me.user_name})"
    else:
        pr = first(a.service_principals.list(filter=f'applicationId eq "{boot_app}"')) if who == "bootstrap" else \
             first(a.service_principals.list(filter=f'displayName eq "{who}"'))
        label = who
    if pr is None or admins is None:
        plan.append(("B stewards", "ADD (after group exists)" if dry_run else "NOT FOUND", label, "hxg_data_admins")); continue
    if pr.id in members_of(admins.id):
        plan.append(("B stewards", "NO CHANGE", label, "already in hxg_data_admins"))
    else:
        act("B stewards", "ADD MEMBER", label, "hxg_data_admins", lambda i=pr.id: add_member(admins, i))
    if who == "bootstrap":   # catalog isolation / binding calls need a workspace admin identity
        act("B stewards", "ENSURE WORKSPACE ADMIN", label, "needed for catalog isolation", lambda i=pr.id: assign(i, admin=True))

# COMMAND ----------

# DBTITLE 1,C. SCIM groups from the identity provider (Entra ID): nest + assign to workspace
report = []
if personas["identity_source"] == "entra":
    for g in personas["groups"]:
        entra = g.get("idp_group")
        if not entra:
            continue
        ext = acct_group(entra)
        if ext is None:
            report.append((g["name"], entra, "MISSING in account", "-", "-"))
            plan.append(("C entra", "MISSING", entra, "not in the Databricks account yet (check automatic identity management / SCIM app)"))
            continue
        full = a.groups.get(ext.id)
        source = "Entra ID" if getattr(full, "external_id", None) else "Databricks-managed (NOT from Entra)"
        hx = groups.get(g["name"])
        nested = hx is not None and ext.id in members_of(hx.id)
        if nested:
            plan.append(("C entra", "NO CHANGE", entra, f"already nested in {g['name']}"))
        else:
            act("C entra", "NEST", entra, f"inside {g['name']}", lambda h=hx, e=ext.id: add_member(h, e))
        if str(ext.id) in in_ws:
            plan.append(("C entra", "NO CHANGE", entra, "already assigned to workspace"))
        else:
            act("C entra", "ASSIGN TO WORKSPACE", entra, "USER", lambda e=ext.id: assign(e))
        people = [m.display for m in (full.members or []) if "Users" in (m.ref or "")]
        report.append((g["name"], entra, source, "yes" if nested or not dry_run else "planned", len(people)))
    display(spark.createDataFrame(report or [("-", "-", "-", "-", 0)],
            "hxg_group string, entra_group string, source string, nested string, people_visible int"))
else:
    # csv fallback (no IdP): governance/hr_directory.csv is pushed through the account SCIM API
    idp_to_hx = {g["idp_group"]: g["name"] for g in personas["groups"] if g.get("idp_group")}
    with open(f"{root}/governance/hr_directory.csv", encoding="utf-8") as f:
        for row in csv.DictReader(f):
            if row["email"].startswith("YOUR_EMAIL") or row["status"] != "active":
                continue
            for ig in filter(None, row["idp_groups"].split(";")):
                hx = groups.get(idp_to_hx.get(ig))
                u = first(a.users.list(filter=f'userName eq "{row["email"]}"'))
                if hx is None:
                    continue
                if u is None:
                    u = act("C csv", "CREATE USER", row["email"], ig, lambda e=row["email"]: a.users.create(user_name=e, active=True))
                if u is not None and u.id not in members_of(hx.id):
                    act("C csv", "ADD MEMBER", row["email"], hx.display_name, lambda h=hx, i=u.id: add_member(h, i))

# COMMAND ----------

# DBTITLE 1,D. Personas: test identities with their own OAuth secrets
scopes = [s.name for s in w.secrets.list_scopes()]
if p_scope not in scopes:
    act("D personas", "CREATE SECRET SCOPE", p_scope, "persona OAuth secrets", lambda: w.secrets.create_scope(scope=p_scope))
have_keys = {s.key for s in w.secrets.list_secrets(p_scope)} if p_scope in scopes else set()

for sp_cfg in personas["service_principals"]:
    name = sp_cfg["name"]
    sp = first(a.service_principals.list(filter=f'displayName eq "{name}"'))
    if sp is None:
        sp = act("D personas", "CREATE SERVICE PRINCIPAL", name, sp_cfg["story"],
                 lambda n=name: a.service_principals.create(display_name=n, active=True))
    else:
        plan.append(("D personas", "NO CHANGE", name, "exists"))
    if sp is None:   # dry run: the rest is planned
        plan.append(("D personas", "PLAN", name, f"secret, groups {sp_cfg['groups']}, entitlements, warehouse CAN_USE")); continue
    for gname in sp_cfg["groups"]:
        grp = groups.get(gname)
        if grp is not None and sp.id not in members_of(grp.id):
            act("D personas", "ADD MEMBER", name, gname, lambda g=grp, i=sp.id: add_member(g, i))
    if str(sp.id) not in in_ws:
        act("D personas", "ASSIGN TO WORKSPACE", name, "USER", lambda i=sp.id: assign(i))
    if f"{name}-secret" not in have_keys:
        def _secret(sp=sp, name=name):
            sec = a.service_principal_secrets.create(service_principal_id=sp.id)
            w.secrets.put_secret(p_scope, f"{name}-client-id", string_value=sp.application_id)
            w.secrets.put_secret(p_scope, f"{name}-secret", string_value=sec.secret)
        act("D personas", "CREATE OAUTH SECRET", name, f"stored in scope {p_scope}", _secret)
    if not dry_run:
        ws_sp = wait(lambda n=name: first(w.service_principals.list(filter=f'displayName eq "{n}"')), f"{name} in workspace")
        if ws_sp:
            w.service_principals.patch(id=ws_sp.id, schemas=PATCH, operations=[iam.Patch(op=iam.PatchOp.ADD,
                path="entitlements", value=[{"value": "workspace-access"}, {"value": "databricks-sql-access"}])])
        if wh:
            w.warehouses.update_permissions(warehouse_id=wh, access_control_list=[dbsql.WarehouseAccessControlRequest(
                service_principal_name=sp.application_id, permission_level=dbsql.WarehousePermissionLevel.CAN_USE)])

# COMMAND ----------

# DBTITLE 1,Result
changes = [p for p in plan if p[1] not in ("NO CHANGE",) and not p[1].startswith("ENTITLEMENTS ALREADY")]
display(spark.createDataFrame(plan, "step string, action string, target string, detail string"))
missing = [p for p in plan if p[1] in ("MISSING", "NOT FOUND")]
print(f"{'DRY RUN - ' if dry_run else ''}{len(changes)} change(s); {len(missing)} problem(s)")
assert dry_run or not missing, f"identity problems: {missing}"
dbutils.notebook.exit(f"{'planned' if dry_run else 'applied'}: {len(changes)} change(s)")

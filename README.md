# Point 2 — Unity Catalog design as code

Helix Health's whole Unity Catalog design (identities, catalogs, schemas, tags, grants, masking functions and ABAC
policies) is written down in `governance/*.yaml`. A merge to `main` deploys it: **dev first, then prod after a human
approval**. Nothing is clicked by hand. Anything someone changes by hand is caught as drift.

---

## What one deploy creates

One job, `[<target>] Point 2 - UC design deploy (<catalog>)`, runs these steps in order. It runs once for `hxg_dev`
and once for `hxg_prod`.

| Step | Notebook | Creates |
|---|---|---|
| 00 Identity | `jobs/00_apply_identity` | 10 account groups `hxg_*`; the 9 Entra ID groups `SG-DBX-HX-*` added to the workspace and nested into the matching `hxg_*` group; 7 test identities `hxg-sp-*` with their OAuth secrets in scope `hxg_personas`; the deployer and the admin service principal added to `hxg_data_admins` |
| 01 Layout | `jobs/01_apply_layout` | catalog `hxg_dev` (open) or `hxg_prod` (isolated, bound to this workspace), owned by `hxg_data_admins`; schemas `raw`, `customer`, `clinical`, `analytics`, `gov` with comments and tags |
| 02 Tag policies | `jobs/02_apply_tag_policies` | Point 2's own 6 governed tags: `hxg_pii`, `hxg_phi`, `hxg_geo_region`, `hxg_data_classification`, `hxg_data_domain`, `hxg_regulation`. The identity running the job creates them (and so manages them); only `hxg_data_admins` may assign them |
| 03 Sample data | `jobs/03_load_sample_data` | 5 synthetic tables: `raw.members_raw`, `customer.members`, `clinical.encounters`, `analytics.encounter_kpis_monthly`, `analytics.member_features_deid` (only if missing) |
| 04 Tag assignments | `jobs/04_apply_tag_assignments` | catalog and schema tags from `catalogs.yaml`; column tags from `classification_rules.yaml` (which columns are PII / PHI / region) |
| 05 Grants | `jobs/05_reconcile_grants` | permissions per group from `role_matrix.yaml` (RBAC) |
| 06 Functions | `jobs/06_deploy_udfs` | 7 functions in `gov`: `mask_email`, `mask_phone`, `mask_last4`, `mask_redact`, `mask_dob`, `mask_phi`, `filter_region` |
| 07 Function tests | `jobs/07_udf_unit_tests` | nothing — checks every function returns what it should |
| 08 Policies | `jobs/08_reconcile_policies` | 9 ABAC policies from `abac_policies.yaml`: 6 column masks (name/address, email, phone, national ID, date of birth, PHI) and 3 region row filters (EU, US, BR) |
| 09 Persona tests | `jobs/09_persona_access_tests` | nothing — each test identity runs queries to prove what it can and cannot see (the gate for prod) |
| 10 Drift check | `jobs/10_drift_check` | table `gov.governance_drift_log`; real drift fails the run |

The deploy also creates two jobs per target: the deploy job, and a nightly drift check that starts **paused**.

**Totals for dev + prod:** 2 catalogs, 10 schemas, 12 tables, 14 functions, 18 policies, 10 groups,
7 test identities, 1 secret scope, 6 governed tags, 9 Entra groups added to the workspace, 4 jobs.

**Fully separate from Points 1, 3, 4, 5.** Everything Point 2 creates has its own `hxg` name: catalogs, groups,
test identities, secret scope, functions, policies **and governed tags** (`hxg_*`, not the `pii` / `phi` / … keys of
Point 1). Governed tags are account-wide and only their manager can let others assign them, so sharing Point 1's tags
would make the CI/CD identity depend on whoever ran Point 1. The only shared prerequisites are the admin service
principal and its two secrets in `helix_poc`, the SQL warehouse, and the Entra ID groups.

**Safe by default:** missing things are always created. Nothing is revoked, dropped, replaced or untagged unless
the run has `allow_destructive = true`. A run with `dry_run = true` only prints the plan.

---

## Folder layout

```
databricks.yml                 the bundle: variables, the two jobs, dev and prod targets
governance/
  personas.yaml                groups, their Entra ID group, test identities, who is a steward
  catalogs.yaml                catalogs, schemas, owners, isolation, tags
  governed_tags.yaml           tag keys and allowed values
  classification_rules.yaml    which columns get which tags
  role_matrix.yaml             grants per group (RBAC)
  udfs.sql                     masking and row-filter functions
  abac_policies.yaml           ABAC column masks and row filters
  hr_directory.csv             synthetic people for the sample data
jobs/00 … 10                   one notebook per step (table above)
lib/gov_lib.py                 shared helpers (plan, diff, drift)
validate_governance.py         offline rule check, run on every pull request
.github/workflows/pr.yml       pull request: rules + validate + plan on dev (changes nothing)
.github/workflows/deploy.yml   merge to main: dev → approval → prod
azure-pipelines.yml            same flow for Azure DevOps
scripts/deploy.ps1 | .sh       same flow from a laptop
tests/test_as_entra_user.sql   manual check as a real Entra ID user
```

---

## Prerequisites (once)

| # | What | Where |
|---|---|---|
| 1 | Unity Catalog metastore attached; **serverless** compute enabled | Account console |
| 2 | A **serverless SQL warehouse**; its id in `databricks.yml` → `warehouse_id` | SQL → Warehouses |
| 3 | `databricks.yml`: check `account_id`, `alert_email`, and the dev `root_path` (the deploying person's user folder) | this repo |
| 4 | **Admin service principal** (here: `helix_bootstrap_poc`) with the **Account admin** role and an OAuth secret. It creates groups and test identities and isolates the prod catalog. Its name does not matter: the code finds it by its Application ID. Do **not** add it to the workspace by hand — step 00 makes it a workspace admin | Account console → User management → Service principals |
| 5 | Secret scope **`helix_poc`** with two secrets: `bootstrap-client-id` (its Application ID) and `bootstrap-secret` (its OAuth secret). See *Adding the secrets* below | workspace |
| 6 | The 9 **Entra ID groups** `SG-DBX-HX-*` visible in the Databricks account (automatic identity management). Do not add them to the workspace by hand — step 00 does it | Azure portal |
| 7 | **CI/CD service principal `hx-cicd`**: workspace admin, with an OAuth secret | Account console |
| 8 | **GitHub**: repository variable `DATABRICKS_HOST` = the workspace URL; secrets `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET` = `hx-cicd`'s Application ID and OAuth secret; environment **`prod`** with required reviewers (this is the approval gate) | GitHub → Settings → Secrets and variables / Environments |

The same scope `helix_poc` is used by Points 1, 3, 4 and 5 (they also need `pg-user` and `pg-password`; Point 2 does not).

### Adding the secrets (no CLI needed)

1. Create the scope: run `_setup/01_prerequisites` from the main package once, or in any notebook:
   `from databricks.sdk import WorkspaceClient; WorkspaceClient().secrets.create_scope(scope="helix_poc")`
2. In a **temporary** notebook, run this cell; it shows two empty boxes at the top:
   ```python
   for k in ["bootstrap-client-id", "bootstrap-secret"]:
       dbutils.widgets.text(k, "")
   ```
3. Paste the Application ID and the OAuth secret into the boxes, then run:
   ```python
   from databricks.sdk import WorkspaceClient
   w = WorkspaceClient()
   for k in ["bootstrap-client-id", "bootstrap-secret"]:
       v = dbutils.widgets.get(k).strip(); assert v, f"{k} is empty"
       w.secrets.put_secret(scope="helix_poc", key=k, string_value=v)
   print([s.key for s in w.secrets.list_secrets("helix_poc")])
   dbutils.widgets.removeAll()
   ```
4. Delete the temporary notebook. Never type a secret directly into code: it stays in the notebook's history.

---

## How to deploy

### From this Git folder (normal way)
1. Change what you need in `governance/*.yaml` (or nothing, for the first deploy).
2. **Pull request** (optional): GitHub runs the offline rules, validates the bundle and prints a **plan** on dev.
   Nothing changes in Databricks. The rendered policy SQL is attached to the run for the reviewer.
3. **Commit and push to `main`** (Git folder → branch `main` → Commit & Push).
4. GitHub → Actions → `point2-deploy`: the `rules` and `dev` stages run and create / update `hxg_dev`.
5. The `prod` stage waits for a reviewer: **Review deployments → Approve**.
   It first prints the plan (dry run), then creates / updates `hxg_prod` and runs the persona tests and drift check.
6. In Databricks → Jobs, open `[prod] Point 2 - UC design deploy (hxg_prod)`: every task green = done.

A second deploy with no changes reports **NO CHANGE** everywhere.

### From a laptop (no GitHub)
Install and log in to the Databricks CLI (profile `poc`), then from this folder:
`./scripts/deploy.sh` (or `.\scripts\deploy.ps1` on Windows). `DRY_RUN=1` / `-DryRun` = plan only.

### Run again by hand
Jobs → the deploy job → **Run now with different parameters**:
`dry_run = true` to see the plan, `allow_destructive = true` to also remove things that are no longer in the YAML.

---

## Showing drift (demo)

1. Grant something by hand that is not in `role_matrix.yaml`, e.g.
   `GRANT SELECT ON SCHEMA hxg_dev.raw TO hxg_analysts_eu;`
2. Run the drift check job (or the deploy job).
3. The run fails on step 10 and the change is listed in `hxg_dev.gov.governance_drift_log`.
4. Remove the grant, or run the deploy with `allow_destructive = true`, which puts the YAML back in charge.

---

## Starting again from nothing

There is no teardown job for Point 2. To reset, as a workspace / account admin:
1. Delete the 4 Point 2 jobs (Jobs → filter "Point 2").
2. Delete the bundle folders: `/Workspace/Shared/.bundle/hxg_uc_design` and `.bundle/hxg_uc_design` in your user folder.
3. `DROP CATALOG hxg_dev CASCADE; DROP CATALOG hxg_prod CASCADE;`
4. Delete the secret scope `hxg_personas`.
5. Delete the 6 `hxg_*` governed tags (Catalog Explorer → Governed tags).
6. In the Account console, delete the 10 `hxg_*` groups and the 7 `hxg-sp-*` service principals.
   (Remove the `SG-DBX-HX-*` groups from the workspace only if you want to show step 00 adding them again.)
7. Deploy again.

Delete the jobs **and** the bundle folders together. If only the folders are deleted, the next deploy does not
know the old jobs and creates duplicates next to them.

---

## Troubleshooting

| Message | Fix |
|---|---|
| `Secret does not exist with scope: helix_poc` | prerequisite 5 |
| account call fails / `not an account admin` | prerequisite 4: the admin service principal needs the Account admin role, and the secrets must be its current ones |
| `MISSING in account` for an `SG-DBX-HX-*` group | prerequisite 6: the Entra ID group is not synced to the Databricks account yet |
| prod waits forever | GitHub → Actions → the run → **Review deployments** (prerequisite 8, environment `prod`) |
| persona test fails right after the first deploy | group membership takes a few minutes to reach the workspace: run the job again |
| `not authorized to update the tag assignment for the following tag policies` | the `hxg_*` tag was created by another identity: give `hxg_data_admins` the Manage permission on it (Catalog Explorer → Governed tags → the tag → Permissions), or delete the tag and run the job again so it is recreated by the job |
| step 10 fails | real drift: see `gov.governance_drift_log` (section *Showing drift*) |

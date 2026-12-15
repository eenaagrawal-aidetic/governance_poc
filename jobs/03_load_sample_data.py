# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Sample data — synthetic tables so the controls can be proven
# MAGIC
# MAGIC A governance design is only provable on data. This task creates a small synthetic Helix Health dataset
# MAGIC (EU / US / BR, PII + PHI, nobody real) **only for tables that don't exist yet** — it never overwrites data.
# MAGIC In a real rollout the pipelines own the data and `seed_sample_data` is set to `false`.
# MAGIC
# MAGIC | Table | Rows | Sensitive columns (tagged by task 04) |
# MAGIC |---|---|---|
# MAGIC | `raw.members_raw` | 300 | name, email, phone, national_id, dob, address, region |
# MAGIC | `customer.members` | 300 | same, cleaned |
# MAGIC | `clinical.encounters` | 1,200 | mrn, diagnosis_code, diagnosis_desc, region |
# MAGIC | `analytics.encounter_kpis_monthly` | aggregated | none |
# MAGIC | `analytics.member_features_deid` | 300 | none (pseudonymised key, age band) |

# COMMAND ----------

import random, datetime as dt
from pyspark.sql import functions as F

catalog = dbutils.widgets.get("catalog")

# --- from-scratch dry run: the catalog does not exist yet, so there is nothing to compare against ---
try:
    _dry = dbutils.widgets.get("dry_run").lower() == "true"
except Exception:
    _dry = False
if _dry and catalog not in {r[0] for r in spark.sql("SHOW CATALOGS").collect()}:
    dbutils.notebook.exit(f"DRY RUN: {catalog} does not exist yet - task 01 creates it; this task will then create everything it owns")
def param(name, default):
    try:
        v = dbutils.widgets.get(name); return v if v != "" else default
    except Exception:
        return default
seed    = param("seed_sample_data", "true").lower() == "true"
dry_run = param("dry_run", "false").lower() == "true"
if not seed:
    dbutils.notebook.exit("seed_sample_data=false - skipped")

TABLES = ["raw.members_raw", "customer.members", "clinical.encounters",
          "analytics.encounter_kpis_monthly", "analytics.member_features_deid"]
missing = [t for t in TABLES if not spark.catalog.tableExists(f"{catalog}.{t}")]
print("missing tables:", missing or "none")
if dry_run or not missing:
    dbutils.notebook.exit(f"{'DRY RUN - would create' if dry_run else 'nothing to create'}: {missing}")

# COMMAND ----------

random.seed(7)
FIRST = ["Anna", "Lukas", "Sofia", "Mateo", "Emma", "Noah", "Lea", "Gabriel", "Julia", "Lucas", "Olivia", "Liam"]
LAST  = ["Muller", "Schmidt", "Dubois", "Garcia", "Silva", "Santos", "Oliveira", "Smith", "Johnson", "Brown"]
GEO   = {"EU": ("DE", "Berlin", "+49"), "BR": ("BR", "Sao Paulo", "+55"), "US": ("US", "Boston", "+1")}
ICD   = [("E11.9", "Type 2 diabetes"), ("I10", "Essential hypertension"), ("J45.909", "Asthma"),
         ("F32.9", "Major depressive disorder"), ("Z00.00", "General adult examination")]

members = []
for i in range(1, 301):
    region = random.choices(["EU", "US", "BR"], weights=[40, 40, 20])[0]
    country, city, cc = GEO[region]
    fn, ln = random.choice(FIRST), random.choice(LAST)
    members.append(dict(member_id=f"G{i:05d}", first_name=fn, last_name=ln, email=f"{fn.lower()}.{ln.lower()}{i}@example-mail.com",
                        phone=f"{cc} {random.randint(200, 999)} {random.randint(1000, 9999)}",
                        national_id=f"{region}-{random.randint(10000000, 99999999)}",
                        dob=dt.date(1945, 1, 1) + dt.timedelta(days=random.randint(0, 22000)),
                        address=f"{random.randint(1, 200)} Main St", city=city, country=country, region=region))
encounters = []
for i in range(1, 1201):
    m = members[random.randint(0, 299)]
    code, desc = random.choice(ICD)
    encounters.append(dict(encounter_id=f"GE{i:06d}", member_id=m["member_id"], mrn=f"MRN-{int(m['member_id'][1:]) * 7919 % 10_000_000:07d}",
                           encounter_date=dt.date(2025, 1, 1) + dt.timedelta(days=random.randint(0, 700)),
                           diagnosis_code=code, diagnosis_desc=desc, encounter_cost=round(random.uniform(60, 4000), 2),
                           region=m["region"]))
spark.createDataFrame(members).createOrReplaceTempView("_members")
spark.createDataFrame(encounters).createOrReplaceTempView("_encounters")

SQL = {
    "raw.members_raw": f"""CREATE TABLE IF NOT EXISTS {catalog}.raw.members_raw
        COMMENT 'Bronze copy of the CRM member master (synthetic). Contains direct identifiers.'
        AS SELECT *, current_timestamp() AS _ingested_at FROM _members""",
    "customer.members": f"""CREATE TABLE IF NOT EXISTS {catalog}.customer.members
        COMMENT 'Silver member master (synthetic). Contains PII - masked by ABAC for anyone without clearance.'
        AS SELECT member_id, first_name, last_name, lower(email) AS email, phone, national_id, dob, address, city, country, region
           FROM {catalog}.raw.members_raw""",
    "clinical.encounters": f"""CREATE TABLE IF NOT EXISTS {catalog}.clinical.encounters
        COMMENT 'Silver encounters (synthetic). Contains PHI (diagnosis, MRN).'
        AS SELECT * FROM _encounters""",
    "analytics.encounter_kpis_monthly": f"""CREATE TABLE IF NOT EXISTS {catalog}.analytics.encounter_kpis_monthly
        COMMENT 'Gold: monthly encounter KPIs per region. Aggregated, no personal data.'
        AS SELECT region, date_trunc('MONTH', encounter_date) AS month, count(*) AS encounters,
                  round(sum(encounter_cost), 2) AS total_cost FROM {catalog}.clinical.encounters GROUP BY ALL""",
    "analytics.member_features_deid": f"""CREATE TABLE IF NOT EXISTS {catalog}.analytics.member_features_deid
        COMMENT 'Gold: de-identified member features. Pseudonymised key and age band, no direct identifiers.'
        AS SELECT sha2(concat(member_id, 'hxg-demo-salt'), 256) AS member_key,
                  CASE WHEN year(current_date()) - year(dob) < 30 THEN '18-29'
                       WHEN year(current_date()) - year(dob) < 50 THEN '30-49'
                       WHEN year(current_date()) - year(dob) < 65 THEN '50-64' ELSE '65+' END AS age_band, region
           FROM {catalog}.customer.members""",
}
for t in TABLES:   # dependency order
    if t in missing:
        spark.sql(SQL[t]); print("created", f"{catalog}.{t}", spark.table(f"{catalog}.{t}").count(), "rows")
dbutils.notebook.exit(f"created: {missing}")

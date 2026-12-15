-- =============================================================================
-- Run in the Databricks SQL editor WHILE LOGGED IN AS AN ENTRA TEST USER
-- (e.g. priya.test@<tenant>.onmicrosoft.com in an incognito window).
-- Re-run after every change in the Azure portal (joiner / mover / leaver):
-- the answer changes with NO change in Databricks. That is the SCIM-from-IdP proof.
-- =============================================================================

-- 1. Who am I, and which hx_* groups do I resolve to (through the nested Entra group)?
SELECT current_user() AS me,
       is_account_group_member('hxg_analysts_eu')  AS eu_analyst,
       is_account_group_member('hxg_analysts_us')  AS us_analyst,
       is_account_group_member('hxg_analysts_br')  AS br_analyst,
       is_account_group_member('hxg_pii_readers')  AS pii_cleared,
       is_account_group_member('hxg_phi_readers')  AS phi_cleared;

-- 2. Row filter: which regions can I see?   (EU analyst -> only EU)
SELECT region, count(*) AS members FROM hxg_prod.customer.members GROUP BY region ORDER BY region;

-- 3. Column masks                         (not PII-cleared -> [REDACTED], a****@..., ***-***-1234)
SELECT member_id, first_name, email, phone, national_id, dob FROM hxg_prod.customer.members ORDER BY member_id LIMIT 3;

-- 4. PHI mask                              (not PHI-cleared -> [PHI])
SELECT encounter_id, mrn, diagnosis_code, diagnosis_desc FROM hxg_prod.clinical.encounters ORDER BY encounter_id LIMIT 3;

-- 5. RBAC: an analyst must NOT read bronze (expect a permission error)
SELECT count(*) FROM hxg_prod.raw.members_raw;

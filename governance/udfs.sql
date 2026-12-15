-- Masking / filtering UDFs used by ABAC policies. __CATALOG__ is replaced at deploy time,
-- so the same file is deployed to hx_dev first (tested) and then to hx_prod.
-- Rule: UDFs contain only the transformation. WHO is decided by the policy's TO/EXCEPT.

CREATE OR REPLACE FUNCTION __CATALOG__.gov.mask_email(v STRING) RETURNS STRING
COMMENT 'ABAC mask: first letter + domain, e.g. a****@example.com'
RETURN CASE WHEN v IS NULL THEN NULL ELSE concat(left(v, 1), '****@', substring_index(v, '@', -1)) END;

CREATE OR REPLACE FUNCTION __CATALOG__.gov.mask_phone(v STRING) RETURNS STRING
COMMENT 'ABAC mask: keep last 4 digits'
RETURN CASE WHEN v IS NULL THEN NULL ELSE concat('***-***-', right(regexp_replace(v, '[^0-9]', ''), 4)) END;

CREATE OR REPLACE FUNCTION __CATALOG__.gov.mask_last4(v STRING) RETURNS STRING
COMMENT 'ABAC mask: national identifiers (SSN / CPF / EU id) - keep last 4'
RETURN CASE WHEN v IS NULL THEN NULL ELSE concat(repeat('*', greatest(length(v) - 4, 0)), right(v, 4)) END;

CREATE OR REPLACE FUNCTION __CATALOG__.gov.mask_redact(v STRING) RETURNS STRING
COMMENT 'ABAC mask: full redaction (names, addresses)'
RETURN CASE WHEN v IS NULL THEN NULL ELSE '[REDACTED]' END;

CREATE OR REPLACE FUNCTION __CATALOG__.gov.mask_dob(v DATE) RETURNS DATE
COMMENT 'ABAC mask: generalise date of birth to 1 Jan of the year (HIPAA Safe Harbor keeps year only)'
RETURN CASE WHEN v IS NULL THEN NULL ELSE make_date(year(v), 1, 1) END;

CREATE OR REPLACE FUNCTION __CATALOG__.gov.mask_phi(v STRING) RETURNS STRING
COMMENT 'ABAC mask: protected health information'
RETURN CASE WHEN v IS NULL THEN NULL ELSE '[PHI]' END;

CREATE OR REPLACE FUNCTION __CATALOG__.gov.filter_region(region STRING, allowed STRING) RETURNS BOOLEAN
COMMENT 'ABAC row filter: keep rows whose residency region equals the allowed region passed by the policy'
RETURN region = allowed;

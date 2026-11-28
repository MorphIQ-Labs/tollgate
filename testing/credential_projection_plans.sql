-- Local Docker fixture only; all data changes roll back on completion or disconnect.
-- psql must use ON_ERROR_STOP=1. Measures the same predicates, range and lookahead as KeySource.
BEGIN;
TRUNCATE tollgate_credential_keys CASCADE;
INSERT INTO tollgate_credential_keys (key_id, account_id, principal, digest, revoked_at_us, not_after_is_lower_bound)
SELECT decode(lpad(to_hex(n),32,'0'),'hex'), a.account_id,
       decode(lpad(to_hex(n),32,'0'),'hex'),
       decode(lpad(to_hex(n),32,'0') || repeat('0',32),'hex'),
       CASE WHEN n <= 100000 THEN 0 ELSE NULL END, FALSE
FROM generate_series(1,100256) n CROSS JOIN (SELECT account_id FROM tollgate_accounts LIMIT 1) a;
ANALYZE tollgate_credential_keys;
EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
WITH page AS MATERIALIZED (
SELECT key_id, account_id, principal, digest, not_after_floor_us, not_after_submicro_ns, not_after_is_lower_bound
FROM tollgate_credential_keys WHERE revoked_at_us IS NULL
AND (not_after_floor_us IS NULL OR not_after_submicro_ns IS NULL
     OR (not_after_floor_us, not_after_submicro_ns) > (100000000, 0))
AND key_id >= decode(repeat('0',32),'hex') AND octet_length(key_id) = 16 ORDER BY key_id LIMIT 65
), shared AS (
SELECT principal FROM tollgate_credential_keys WHERE revoked_at_us IS NULL
AND (not_after_floor_us IS NULL OR not_after_submicro_ns IS NULL
     OR (not_after_floor_us, not_after_submicro_ns) > (100000000, 0))
AND principal IN (SELECT principal FROM page)
GROUP BY principal HAVING count(*) > 1
)
SELECT page.*, shared.principal IS NOT NULL
FROM page LEFT JOIN shared ON shared.principal = page.principal ORDER BY page.key_id;
EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
WITH page AS MATERIALIZED (
SELECT key_id, account_id, principal, digest, not_after_floor_us, not_after_submicro_ns, not_after_is_lower_bound
FROM tollgate_credential_keys WHERE revoked_at_us IS NULL
AND (not_after_floor_us IS NULL OR not_after_submicro_ns IS NULL
     OR (not_after_floor_us, not_after_submicro_ns) > (100000000, 0))
AND key_id > decode(lpad(to_hex(100128),32,'0'),'hex') AND octet_length(key_id) = 16 ORDER BY key_id LIMIT 65
), shared AS (
SELECT principal FROM tollgate_credential_keys WHERE revoked_at_us IS NULL
AND (not_after_floor_us IS NULL OR not_after_submicro_ns IS NULL
     OR (not_after_floor_us, not_after_submicro_ns) > (100000000, 0))
AND principal IN (SELECT principal FROM page)
GROUP BY principal HAVING count(*) > 1
)
SELECT page.*, shared.principal IS NOT NULL
FROM page LEFT JOIN shared ON shared.principal = page.principal ORDER BY page.key_id;
ROLLBACK;

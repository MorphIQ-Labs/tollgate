-- Account-owned limits (#162): an account's two rate buckets and its in-flight
-- ceiling, with a revision that orders them across every principal.
--
-- Until now they rode in each principal's snapshot and admission ordered them
-- by snapshot generation, which counts one principal's publications. A revoked
-- key's high generation could outrank later changes on its siblings, and a
-- restarted instance then disagreed with a running one.
--
-- Column notes:
--
-- 1. `account_limits JSONB` is the account's members of a snapshot's `limits`
--    object, under the same names, written and read only by the store. NULL
--    means none have been set: the first publication sets them.
--
-- 2. `limits_revision BIGINT NOT NULL DEFAULT 0` is zero exactly while the
--    limits are NULL, and only increases afterwards. Admission carries it as an
--    unsigned 32-bit number, which the CHECK bounds.
--
-- Backfill: none in SQL. Adopting limits from stored snapshots validates each
-- snapshot against them, which only the store's code can do, so
-- `PostgresStore::connect` does it for every account that holds none and has a
-- live snapshot, and reports what it chose. See docs/DESIGN.md.
--
-- Locks and rewrite: `ADD COLUMN` with a constant default records it in the
-- catalogue without touching heap pages. The ACCESS EXCLUSIVE lock is held for
-- the catalogue update and the CHECK's validation, which every existing row
-- passes.
--
-- Compatibility: additive and forward-only. An earlier binary omits both
-- columns, and publishes snapshots that state revision zero, which every newer
-- instance orders below any stamped one. It also accepts a publication whose
-- limits differ from the account's, so changing limits waits until every
-- publisher is upgraded.
--
-- Recovery: reversible; nothing outside this feature reads the columns.
--
--   ALTER TABLE tollgate_accounts
--       DROP CONSTRAINT IF EXISTS tollgate_accounts_limits_paired,
--       DROP COLUMN IF EXISTS account_limits,
--       DROP COLUMN IF EXISTS limits_revision;
--   DELETE FROM _sqlx_migrations WHERE version = 25;

ALTER TABLE tollgate_accounts
    ADD COLUMN account_limits JSONB,
    ADD COLUMN limits_revision BIGINT NOT NULL DEFAULT 0,
    ADD CONSTRAINT tollgate_accounts_limits_paired
        CHECK (limits_revision BETWEEN 0 AND 4294967295
               AND (account_limits IS NULL) = (limits_revision = 0));

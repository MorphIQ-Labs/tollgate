-- Budget and key-snapshot authority (#186): which control-plane authority set
-- each account's budget schedule, and which wrote each principal's current
-- snapshot or tombstone.
--
-- They complete the operator hold 0031 gave capacity class. A provisioner may
-- set a budget within its ceiling and publish an approved policy for a key of
-- an account it created, but never over a schedule, policy or withdrawal an
-- operator made: an operator who lowers an allowance, publishes a policy
-- outside the provisioner's templates, or withdraws a key's policy must not
-- see the next plan sync undo it. Each column is read under the lock that
-- orders its writes: `budget_set_by` under the account row's `FOR UPDATE`,
-- `published_by` under the snapshot row's.
--
-- Column notes:
--
-- 1. `tollgate_accounts.budget_set_by`, rewritten by every schedule write: an
--    operator's always records 'Operator', a provisioner's 'Provisioner'
--    unless it repeated the schedule an operator set, which changes nothing.
--
-- 2. `tollgate_snapshots.published_by`, rewritten by every publication that
--    writes and every withdrawal; an operator repeating a withdrawal takes
--    authorship. Republication of an account's status, class or limits
--    restamps the snapshot without changing who chose its policy, and the
--    UPDATEs that do it leave this column alone.
--
-- 3. Existing rows. An operator's account, and a snapshot of a principal that
--    is not the credential of a provisioner's account, are the operator's,
--    which grants a provisioner nothing. A provisioner's account's schedule,
--    and its credentials' snapshots, are attributed to the provisioner,
--    because that is who sets them in the self-service flow. The database
--    cannot tell those from a schedule or policy an operator set on such an
--    account before this migration; re-issuing it as an operator records the
--    hold, and the audit log's operator `set_budget_schedule`,
--    `publish_key_snapshot` and `remove_key_snapshot` events name them
--    (CONTROL_PLANE_SECURITY.md).
--
-- 4. Rows a binary predating this migration inserts. An account's schedule
--    author is its `origin`, as 0031 records for class: the creator chose it.
--    A snapshot's author is derived the way existing rows' are, by a trigger
--    that fills only an omitted value, because both authorities publish and
--    an earlier binary says neither. Without it, a default would either pin
--    every snapshot a provisioner publishes through an earlier server to
--    operators, or hand a provisioner an operator's publication; the trigger
--    takes the second reading only for credentials of provisioners'
--    accounts, the same reading the backfill takes.
--
-- 5. Named strings and CHECKs, as the other authority columns use them: the
--    Rust decoder refuses any value outside the pair rather than defaulting.
--
-- 6. No index. Both columns are read only from an already-located row.
--
-- Locks: neither ADD COLUMN rewrites its table; the DEFAULT on
-- `published_by` exists only so the ADD does not, and is dropped at once, so
-- every existing row keeps 'Operator' until the backfill updates the
-- provisioners'. The migration's transaction holds ACCESS EXCLUSIVE on both
-- tables from the first ALTER until commit, through the UPDATEs of provisioned
-- accounts and their credentials' snapshots, during which reads and writes of
-- either wait.
--
-- Compatibility: additive and forward-only. A server predating it neither
-- reads nor writes the columns, so it neither enforces the holds nor records
-- an operator's change through it; re-issue such changes once every server
-- runs this version. Its UPDATEs leave the columns as they were.
--
-- Recovery: reversible.
--
--   DROP TRIGGER IF EXISTS tollgate_snapshots_published_by ON tollgate_snapshots;
--   DROP FUNCTION IF EXISTS tollgate_snapshot_published_by_default();
--   DROP TRIGGER IF EXISTS tollgate_accounts_budget_set_by ON tollgate_accounts;
--   DROP FUNCTION IF EXISTS tollgate_budget_set_by_creator();
--   ALTER TABLE tollgate_snapshots
--       DROP CONSTRAINT IF EXISTS tollgate_snapshots_published_by_known,
--       DROP COLUMN IF EXISTS published_by;
--   ALTER TABLE tollgate_accounts
--       DROP CONSTRAINT IF EXISTS tollgate_accounts_budget_set_by_known,
--       DROP COLUMN IF EXISTS budget_set_by;
--   DELETE FROM _sqlx_migrations WHERE version = 32;
--
-- Dropping them forgets which schedules and policies an operator set;
-- schedules, snapshots, balances and usage are untouched.

ALTER TABLE tollgate_accounts
    ADD COLUMN budget_set_by TEXT NOT NULL DEFAULT 'Operator',
    ADD CONSTRAINT tollgate_accounts_budget_set_by_known
        CHECK (budget_set_by IN ('Operator', 'Provisioner'));

UPDATE tollgate_accounts
    SET budget_set_by = 'Provisioner'
    WHERE origin = 'Provisioner';

CREATE FUNCTION tollgate_budget_set_by_creator() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    NEW.budget_set_by := NEW.origin;
    RETURN NEW;
END;
$$;

CREATE TRIGGER tollgate_accounts_budget_set_by
    BEFORE INSERT ON tollgate_accounts
    FOR EACH ROW EXECUTE FUNCTION tollgate_budget_set_by_creator();

ALTER TABLE tollgate_snapshots
    ADD COLUMN published_by TEXT NOT NULL DEFAULT 'Operator',
    ADD CONSTRAINT tollgate_snapshots_published_by_known
        CHECK (published_by IN ('Operator', 'Provisioner'));

ALTER TABLE tollgate_snapshots ALTER COLUMN published_by DROP DEFAULT;

UPDATE tollgate_snapshots AS s
    SET published_by = 'Provisioner'
    FROM tollgate_credential_keys AS k
    JOIN tollgate_accounts AS a ON a.account_id = k.account_id
    WHERE k.principal = s.principal AND a.origin = 'Provisioner';

CREATE FUNCTION tollgate_snapshot_published_by_default() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.published_by IS NULL THEN
        NEW.published_by := CASE
            WHEN EXISTS (
                SELECT 1
                FROM tollgate_credential_keys AS k
                JOIN tollgate_accounts AS a ON a.account_id = k.account_id
                WHERE k.principal = NEW.principal AND a.origin = 'Provisioner'
            ) THEN 'Provisioner'
            ELSE 'Operator'
        END;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER tollgate_snapshots_published_by
    BEFORE INSERT ON tollgate_snapshots
    FOR EACH ROW EXECUTE FUNCTION tollgate_snapshot_published_by_default();

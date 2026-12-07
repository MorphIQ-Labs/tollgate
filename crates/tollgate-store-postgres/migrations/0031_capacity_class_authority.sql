-- Capacity-class authority (#186): which control-plane authority set each
-- account's current capacity class.
--
-- A provisioner whose identity lists a class may set it on an account it
-- created, but never over a class an operator set: an operator who moves an
-- account to `BestEffort` must not see the next plan sync put it back. That
-- rule is decided from this column, read under the same `FOR UPDATE` row lock
-- that serializes class changes, exactly as `status_set_by` (0020) is for
-- status.
--
-- Column notes:
--
-- 1. `capacity_class_set_by TEXT NOT NULL`, rewritten by every class write:
--    an operator's always records 'Operator', a provisioner's records
--    'Provisioner' unless it repeated the class an operator set, which changes
--    nothing.
--
-- 2. Existing rows. An operator's account is the operator's, which grants a
--    provisioner nothing (it cannot reach the account at all). A provisioner's
--    account at `Assured` is the operator's too, and that is the truth: before #186 a
--    provisioner could set only `BestEffort`, so only an operator can have
--    promoted it. A provisioner's account at `BestEffort` is updated to
--    'Provisioner', because that is the class every provisioned account is
--    created with. The one case this misreads is an account an operator
--    demoted to `BestEffort` before this migration: the database cannot tell
--    it from one never reclassified. It matters only once an operator lists
--    `Assured` for the provisioner identity that owns it, and re-issuing the
--    class as an operator records the hold, since every operator class write
--    does; operator `set_capacity_class` audit events name the accounts to
--    re-issue (CONTROL_PLANE_SECURITY.md).
--
-- 3. No default, and a trigger that fills an omitted author. Whoever creates
--    an account sets its class, so a row inserted without an author takes its
--    `origin`: a server predating this migration omits the column, and a
--    default would have created every provisioner's account it makes with an
--    author no provisioner can change. A row that states its author keeps it,
--    whether a current binary wrote it or a data-only restore replays it: a
--    trigger that overwrote the stated value would turn every operator hold in
--    a restored dump into the provisioner's. The default exists only for the
--    ADD, which it keeps from rewriting the table, and is dropped at once.
--
-- 4. Named strings and a CHECK, as `status_set_by` uses them: the Rust decoder
--    refuses any value outside the pair rather than defaulting, so corruption
--    can never read as provisioner authority.
--
-- 5. No index. The column is read only from an already-located row.
--
-- Locks: `ADD COLUMN ... DEFAULT` does not rewrite the table, but the
-- migration's transaction holds ACCESS EXCLUSIVE on `tollgate_accounts` from
-- the ALTER until commit, through the UPDATE of provisioned `BestEffort` rows
-- and the trigger's creation, during which account reads and writes wait.
--
-- Compatibility: additive and forward-only. A server predating it neither
-- reads nor writes the column, and so neither enforces the hold nor records an
-- operator's class change: an operator change made through such a server
-- during a rolling upgrade is not held. Re-issue it once every server runs
-- this version.
--
-- Recovery: reversible.
--
--   DROP TRIGGER IF EXISTS tollgate_accounts_capacity_class_set_by
--       ON tollgate_accounts;
--   DROP FUNCTION IF EXISTS tollgate_capacity_class_set_by_creator();
--   ALTER TABLE tollgate_accounts
--       DROP CONSTRAINT IF EXISTS tollgate_accounts_capacity_class_set_by_known,
--       DROP COLUMN IF EXISTS capacity_class_set_by;
--   DELETE FROM _sqlx_migrations WHERE version = 31;
--
-- Dropping it forgets which classes an operator set; classes, balances and
-- usage are untouched.

ALTER TABLE tollgate_accounts
    ADD COLUMN capacity_class_set_by TEXT NOT NULL DEFAULT 'Operator',
    ADD CONSTRAINT tollgate_accounts_capacity_class_set_by_known
        CHECK (capacity_class_set_by IN ('Operator', 'Provisioner'));

ALTER TABLE tollgate_accounts ALTER COLUMN capacity_class_set_by DROP DEFAULT;

UPDATE tollgate_accounts
    SET capacity_class_set_by = 'Provisioner'
    WHERE origin = 'Provisioner' AND capacity_class = 'BestEffort';

CREATE FUNCTION tollgate_capacity_class_set_by_creator() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.capacity_class_set_by IS NULL THEN
        NEW.capacity_class_set_by := NEW.origin;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER tollgate_accounts_capacity_class_set_by
    BEFORE INSERT ON tollgate_accounts
    FOR EACH ROW EXECUTE FUNCTION tollgate_capacity_class_set_by_creator();

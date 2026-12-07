-- Per-identity provisioner ownership (#187): the provisioner identity that
-- created each account.
--
-- `created_by` is written once, by `create_provisioned_account`, and never
-- changes, like `origin` (0020). It is the control-plane identity's audit
-- name, 1 to 128 ASCII identifier characters, and it is set only on accounts
-- whose `origin` is 'Provisioner'. A provisioner may administer an account only
-- when this names it.
--
-- Existing rows stay NULL: an operator's account has no creator identity, and
-- a provisioner's account from before this migration has an unrecorded one.
-- No provisioner reaches an unattributed account unless the security manifest
-- names one identity as their owner (`owns_unattributed_accounts`), so this
-- migration grants nothing and, until a manifest names that owner, withdraws
-- provisioners' reach to their existing accounts.
--
-- Locks: adding a nullable column with a CHECK constraint takes ACCESS
-- EXCLUSIVE on `tollgate_accounts` briefly and validates the constraint with
-- one scan of existing rows, all NULL, during which account writes wait.
--
-- Compatibility: additive and forward-only. A server predating it neither
-- reads nor writes `created_by`: it checks only that *a* provisioner created
-- an account, so through it any provisioner identity reaches every
-- provisioner-created account, and the accounts it creates have no recorded
-- creator and pass to the owner of unattributed accounts. Per-identity
-- isolation therefore holds only once every server runs a release that has
-- it; CONTROL_PLANE_SECURITY.md gives the rollout order that keeps the window
-- from exposing one identity's accounts to another.
--
-- Recovery: reversible once no server that enforces ownership is running,
-- since those rely on the column.
--
--   ALTER TABLE tollgate_accounts
--       DROP CONSTRAINT IF EXISTS tollgate_accounts_created_by_is_a_provisioner,
--       DROP COLUMN IF EXISTS created_by;
--   DELETE FROM _sqlx_migrations WHERE version = 30;
--
-- Dropping it forgets which identity created each provisioned account; every
-- one becomes unattributed. Balances, statuses and usage are untouched.

ALTER TABLE tollgate_accounts
    ADD COLUMN created_by TEXT,
    ADD CONSTRAINT tollgate_accounts_created_by_is_a_provisioner
        CHECK (created_by IS NULL OR (
            origin = 'Provisioner'
            AND octet_length(created_by) BETWEEN 1 AND 128
            AND created_by ~ '^[A-Za-z0-9@._:/-]+$'));

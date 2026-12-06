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

ALTER TABLE tollgate_accounts
    ADD COLUMN created_by TEXT,
    ADD CONSTRAINT tollgate_accounts_created_by_is_a_provisioner
        CHECK (created_by IS NULL OR (
            origin = 'Provisioner'
            AND octet_length(created_by) BETWEEN 1 AND 128
            AND created_by ~ '^[A-Za-z0-9@._:/-]+$'));

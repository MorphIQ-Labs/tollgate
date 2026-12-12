-- Operator hold on account limits (#205). Only an explicit operator limits
-- write sets the hold, including a repeat. Publication and adoption can
-- initialize limits at revision one without establishing a hold.
--
-- A provisioner's limits change is also refused while `key_policy_held` is
-- set: the limits are stamped into every live snapshot, so an operator's
-- credential policy holds them (0031 backfills that flag).
--
-- Existing rows. Before this migration only an operator could raise a
-- revision or set limits outside a publication, so a provisioned account is
-- held when:
-- * its limits are above revision one; or
-- * its limits exist at revision one but no snapshot of the account was ever
--   stored, so no publication or adoption can have set them.
-- One case remains indistinguishable and reads as unheld: an operator's
-- write at revision one, on an account that has stored snapshots, with
-- credential policies a provisioner published (an operator's own policy is
-- held through `key_policy_held`). A provisioner's bind needs limits equal to
-- an approved template, so such limits equal one; reissue the operator's
-- limits write to hold them. Older writers cannot record holds, so quiesce
-- them before applying the migration and reissuing those limits.
--
-- The constant default needs no table rewrite. The transaction holds
-- ACCESS EXCLUSIVE through the backfill, so account reads and writes wait.
--
-- Recovery: dropping the column loses the holds while preserving all
-- account limits and revisions.
--
--   ALTER TABLE tollgate_accounts DROP COLUMN IF EXISTS limits_held;
--   DELETE FROM _sqlx_migrations WHERE version = 34;

ALTER TABLE tollgate_accounts
    ADD COLUMN limits_held BOOLEAN NOT NULL DEFAULT FALSE;

UPDATE tollgate_accounts
    SET limits_held = TRUE
    WHERE origin = 'Provisioner' AND limits_revision > 1;

UPDATE tollgate_accounts AS a
    SET limits_held = TRUE
    WHERE a.origin = 'Provisioner'
      AND a.limits_revision = 1
      AND NOT EXISTS (
          SELECT 1 FROM tollgate_snapshots AS s WHERE s.account_id = a.account_id);

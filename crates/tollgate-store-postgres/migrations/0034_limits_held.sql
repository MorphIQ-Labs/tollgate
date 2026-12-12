-- Operator hold on account limits (#205). Only an explicit operator limits
-- write sets the hold, including a repeat. Publication and adoption can
-- initialize limits at revision one without establishing a hold.
--
-- Before this migration only an operator could raise an existing revision,
-- so a provisioned account above revision one is held. At revision one an
-- operator write and a first publication are indistinguishable. To preserve
-- an ambiguous hold, reissue the operator limits write before enabling the
-- provisioner route. Older writers cannot record holds, so quiesce them
-- before applying the migration and reissuing those limits.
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

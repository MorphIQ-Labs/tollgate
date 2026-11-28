-- Separate from installing the guards: VALIDATE CONSTRAINT takes SHARE
-- UPDATE EXCLUSIVE, allowing ordinary row reads and writes during the scan of
-- lease history. Existing invalid data aborts this migration and startup, while
-- 0022 stays committed. Reconcile the reported rows from authoritative usage
-- evidence, then retry startup; never erase migration history to bypass it.

ALTER TABLE tollgate_leases
    VALIDATE CONSTRAINT tollgate_leases_restored_nonneg,
    VALIDATE CONSTRAINT tollgate_leases_restored_topup_nonneg,
    VALIDATE CONSTRAINT tollgate_leases_restored_topup_within_proven_spend,
    VALIDATE CONSTRAINT tollgate_leases_restored_allowance_within_spend;

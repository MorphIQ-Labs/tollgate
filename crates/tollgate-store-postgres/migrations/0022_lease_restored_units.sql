-- Compensating credits (#98), lease side: how much of a lease's recorded usage
-- has been credited back, and how much of that went to the top-up bucket.
--
-- A lease draws `from_allowance` units from the allowance and the rest from the
-- top-up, and spends allowance first. Of `used` units, recorded usage
-- therefore proves that `used - from_allowance` came from the top-up, when that
-- is positive, and that at most `from_allowance` came from the allowance. A
-- credit may restore no more to either bucket than that. `used` never
-- decreases, so a bound that holds when a credit is written holds afterwards.
--
-- NOT VALID installs the write guards without scanning lease history under an
-- exclusive lock; 0023 validates them. Every existing row takes zero and
-- satisfies them.
--
-- Compatibility and recovery: docs/USAGE_ACCOUNTING.md.

ALTER TABLE tollgate_leases
    ADD COLUMN restored       BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN restored_topup BIGINT NOT NULL DEFAULT 0,
    ADD CONSTRAINT tollgate_leases_restored_nonneg
        CHECK (restored >= 0) NOT VALID,
    ADD CONSTRAINT tollgate_leases_restored_topup_nonneg
        CHECK (restored_topup >= 0) NOT VALID,
    ADD CONSTRAINT tollgate_leases_restored_topup_within_proven_spend
        CHECK (restored_topup <= GREATEST(used - from_allowance, 0)) NOT VALID,
    ADD CONSTRAINT tollgate_leases_restored_allowance_within_spend
        CHECK (restored >= restored_topup
               AND restored - restored_topup <= LEAST(used, from_allowance)) NOT VALID;

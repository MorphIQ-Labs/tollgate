-- Compensating credits (#98), account side: two counters that a release able to
-- credit a committed charge will write, installed one release ahead of it.
--
-- 1. `restored` is a funding term. The conservation equation becomes
--
--        deposited + overage_recorded + restored
--            = balance + active grants + settled usage + settlement loss
--              + expired
--
--    A credit returns units that a recorded charge consumed. The charge stays
--    in `usage_recorded`, so the returned units need a term of their own on the
--    funding side, as overage did in 0008.
--
-- 2. `overage_forgiven` is outside the equation. Overage was never funded by
--    money, so crediting it grants nothing spendable; the column records how
--    much of `overage_recorded` is no longer owed.
--
-- 3. Neither counter can exceed what it offsets, since each credited unit is a
--    unit of one accepted event. Forgiveness is bounded by recorded overage,
--    and restored units by the rest of recorded usage, the leased part.
--
-- 4. Those bounds keep the funding total in the unit domain, `u64`:
--    `overage_recorded + restored` never passes `usage_recorded`, so the total
--    is at most two `BIGINT` columns' worth, as it was before.
--
-- Backfill: zero, the only value true of an account no credit has touched.
--
-- Locks and rewrite: `ADD COLUMN ... DEFAULT` uses PostgreSQL 11+
-- non-rewriting defaults. `tollgate_accounts` holds one row per account, so
-- the constraints are validated here, under the ACCESS EXCLUSIVE lock.
--
-- Compatibility and recovery: docs/USAGE_ACCOUNTING.md. While no credit is
-- recorded every counter is zero and servers already running read the same
-- ledger. Retain migrations 0021-0024 in any rollback binary.

ALTER TABLE tollgate_accounts
    ADD COLUMN restored         BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN overage_forgiven BIGINT NOT NULL DEFAULT 0,
    ADD CONSTRAINT tollgate_accounts_restored_nonneg
        CHECK (restored >= 0),
    ADD CONSTRAINT tollgate_accounts_overage_forgiven_nonneg
        CHECK (overage_forgiven >= 0),
    ADD CONSTRAINT tollgate_accounts_forgiven_within_overage
        CHECK (overage_forgiven <= overage_recorded),
    ADD CONSTRAINT tollgate_accounts_restored_within_leased_usage
        CHECK (restored <= usage_recorded - overage_recorded);

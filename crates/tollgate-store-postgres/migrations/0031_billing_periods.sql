-- Billing-cycle periods (#186): allowance periods an external billing system
-- starts one at a time, each with its own end.
--
-- `billing_period_end_us` is when the open billing period's allowance expires
-- if no successor starts; NULL under a calendar schedule and for a billing
-- cycle with no period open. It is set only beside `budget_period =
-- 'billing_cycle'`, and always after the period's start. A schedule written
-- before this migration has no billing period, so every existing row is NULL
-- and every existing calendar schedule rolls exactly as before.
--
-- `calendar_funded_us` is the instant an account's calendar funding had reached
-- when it last left a calendar schedule, for no schedule or a billing cycle: the
-- later of its previous value and that schedule's period start. Leaving a
-- billing cycle deposits a calendar allowance only for a calendar period that
-- begins after it, so at most once per calendar period. NULL until an account
-- first leaves a calendar schedule.
--
-- `tollgate_billing_periods` records every accepted start, by the caller's id.
-- The primary key is what makes a start idempotent: a period an account has
-- started never starts again, whatever the caller retries. Starts that amend
-- an open cycle share its `started_at_us`; the latest start time, its latest
-- end and its highest allowance are the current cycle, which bounds what a
-- cycle funds. The id is 1 to 128 visible ASCII bytes, as `BillingPeriodId`
-- validates; instants are microseconds, the precision `period_start_us`
-- already uses.
--
-- Locks: adding three nullable columns, two with CHECK constraints, takes ACCESS
-- EXCLUSIVE on `tollgate_accounts` briefly and validates the constraints with
-- one scan, during which account writes wait. The new table is empty. The
-- expiry sweep's index is built CONCURRENTLY by 0032.
--
-- Compatibility: a server older than this release reads `'billing_cycle'` as
-- an unrecognized period and refuses the row, so once any account has a
-- billing-cycle schedule, do not roll back to an older server.

ALTER TABLE tollgate_accounts
    ADD COLUMN billing_period_end_us BIGINT,
    ADD COLUMN calendar_funded_us BIGINT,
    ADD CONSTRAINT tollgate_accounts_billing_period_end_needs_billing_cycle
        CHECK (billing_period_end_us IS NULL OR budget_period = 'billing_cycle'),
    ADD CONSTRAINT tollgate_accounts_billing_period_ends_after_it_starts
        CHECK (billing_period_end_us IS NULL OR billing_period_end_us > period_start_us);

CREATE TABLE tollgate_billing_periods (
    account_id     BYTEA NOT NULL REFERENCES tollgate_accounts (account_id),
    period_id      TEXT NOT NULL,
    started_at_us  BIGINT NOT NULL,
    ends_at_us     BIGINT NOT NULL,
    allowance      BIGINT NOT NULL,
    PRIMARY KEY (account_id, period_id),
    CONSTRAINT tollgate_billing_periods_id_bounded
        CHECK (octet_length(period_id) BETWEEN 1 AND 128 AND period_id ~ '^[!-~]+$'),
    CONSTRAINT tollgate_billing_periods_ends_after_start
        CHECK (ends_at_us > started_at_us),
    CONSTRAINT tollgate_billing_periods_allowance_nonneg
        CHECK (allowance >= 0)
);

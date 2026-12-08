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
-- `billing_cycle_start_us`, `billing_cycle_end_us`, `billing_cycle_allowance`,
-- `billing_cycle_starts` and `billing_cycle_operator_funded` are the account's
-- current billing cycle: its start (or re-anchor), latest end, highest
-- authorized allowance, how many starts it has recorded (at most 64,
-- `MAX_STARTS_PER_CYCLE`, which bounds the start table per cycle) and whether
-- an operator's start funded it (while open, a provisioner may not leave it).
-- Written with each start and read under the account row lock to decide the
-- next, so no start reads the history. NULL together until the account's
-- first start; they outlive leaving the cycle, so its bound does.
--
-- `tollgate_billing_periods` records every accepted start, by the caller's id.
-- The primary key is what makes a start idempotent: a period an account has
-- started never starts again, whatever the caller retries. Starts that amend
-- an open cycle share its `started_at_us`, unless one re-anchors it at its own
-- start time. The id is 1 to 128 visible ASCII bytes, as `BillingPeriodId`
-- validates; instants are microseconds, the precision `period_start_us`
-- already uses.
--
-- Locks: adding nullable columns with CHECK constraints takes ACCESS
-- EXCLUSIVE on `tollgate_accounts` briefly and validates the constraints with
-- one scan, during which account writes wait. The new table is empty. The
-- expiry sweep's index is built CONCURRENTLY by 0033.
--
-- Compatibility: a server older than this release reads `'billing_cycle'` as
-- an unrecognized period and refuses the row, so once any account has a
-- billing-cycle schedule, do not roll back to an older server.

ALTER TABLE tollgate_accounts
    ADD COLUMN billing_period_end_us BIGINT,
    ADD CONSTRAINT tollgate_accounts_billing_period_end_needs_billing_cycle
        CHECK (billing_period_end_us IS NULL OR budget_period = 'billing_cycle'),
    ADD CONSTRAINT tollgate_accounts_billing_period_ends_after_it_starts
        CHECK (billing_period_end_us IS NULL OR billing_period_end_us > period_start_us),
    ADD COLUMN billing_cycle_start_us BIGINT,
    ADD COLUMN billing_cycle_end_us BIGINT,
    ADD COLUMN billing_cycle_allowance BIGINT,
    ADD COLUMN billing_cycle_starts INTEGER,
    ADD COLUMN billing_cycle_operator_funded BOOLEAN,
    ADD CONSTRAINT tollgate_accounts_billing_cycle_whole
        CHECK ((billing_cycle_start_us IS NULL) = (billing_cycle_end_us IS NULL)
           AND (billing_cycle_start_us IS NULL) = (billing_cycle_allowance IS NULL)
           AND (billing_cycle_start_us IS NULL) = (billing_cycle_starts IS NULL)
           AND (billing_cycle_start_us IS NULL) = (billing_cycle_operator_funded IS NULL)),
    ADD CONSTRAINT tollgate_accounts_billing_cycle_starts_bounded
        CHECK (billing_cycle_starts IS NULL OR billing_cycle_starts BETWEEN 1 AND 64),
    ADD CONSTRAINT tollgate_accounts_billing_cycle_ends_after_it_starts
        CHECK (billing_cycle_end_us IS NULL OR billing_cycle_end_us > billing_cycle_start_us),
    ADD CONSTRAINT tollgate_accounts_billing_cycle_allowance_nonneg
        CHECK (billing_cycle_allowance IS NULL OR billing_cycle_allowance >= 0);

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

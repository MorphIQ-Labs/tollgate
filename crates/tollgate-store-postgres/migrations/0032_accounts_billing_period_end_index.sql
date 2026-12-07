-- no-transaction
-- The rollover sweep's selection for billing-cycle periods (#186): accounts
-- whose open billing period has ended, oldest end first. Partial on an open
-- period, so calendar accounts and closed billing periods are not in it, and
-- the sweep reads only what is due.
--
-- CONCURRENTLY, for the reason 0005 states: a plain CREATE INDEX blocks
-- account writes for its whole duration.
--
-- Deliberately NOT `IF NOT EXISTS`, as in 0005. Recovery, if this migration
-- fails: check
--     SELECT indisvalid FROM pg_index
--      WHERE indexrelid = 'tollgate_accounts_billing_period_due'::regclass;
-- and if it is false, `DROP INDEX tollgate_accounts_billing_period_due;` before
-- re-running. Dropping it is always safe: only query cost depends on it.
CREATE INDEX CONCURRENTLY tollgate_accounts_billing_period_due
    ON tollgate_accounts (budget_period, billing_period_end_us, account_id)
    WHERE billing_period_end_us IS NOT NULL;

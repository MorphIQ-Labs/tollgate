-- Reported failures (#140): a usage event may state the application's code for
-- why the charged work failed, and the ingest that records it may credit it on
-- the reporting instance's authority.
--
-- The column is nullable and unset on every existing row, so adding it rewrites
-- nothing. Both constraints are added NOT VALID and validated by 0027, so the
-- exclusive lock here is held only for the catalogue change.
--
-- Compatibility and recovery: docs/USAGE_CREDITS.md.

ALTER TABLE tollgate_usage_events
    ADD COLUMN failure_code INTEGER,
    ADD CONSTRAINT tollgate_usage_events_failure_code_domain
        CHECK (failure_code BETWEEN 0 AND 65535) NOT VALID;

ALTER TABLE tollgate_usage_credits
    DROP CONSTRAINT tollgate_usage_credits_authority_known,
    ADD CONSTRAINT tollgate_usage_credits_authority_known
        CHECK (authority IN ('Operator', 'Provisioner', 'Instance')) NOT VALID;

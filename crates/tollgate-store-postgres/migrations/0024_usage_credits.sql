-- Compensating credits (#98): the record of one credit against one committed
-- usage event. This release creates the table and writes nothing to it.
--
-- The primary key is the event's `request_id`, so an event is credited at most
-- once whatever the writer does, and the foreign key means no credit can name
-- an event the ledger does not hold. The usage event itself never changes.
--
-- `units` is the event's recorded amount, split by where it went: back to the
-- top-up bucket, back to the current period's allowance, into `expired`
-- because the funding period had closed, or forgiven because the charge was
-- overage. A credit is of a leased charge or of overage, never both.
--
-- `authority`, `actor`, `reason` and the instant are the audit record. The
-- text bounds are in bytes. The instant uses the exact integer pair of 0017.
--
-- Locks: the foreign key takes SHARE ROW EXCLUSIVE on
-- `tollgate_usage_events` to install its triggers, which briefly delays
-- ingest. The new table is empty, so nothing is scanned.
--
-- Compatibility and recovery: docs/USAGE_ACCOUNTING.md.

CREATE TABLE tollgate_usage_credits (
    request_id              BYTEA PRIMARY KEY
        REFERENCES tollgate_usage_events (request_id),
    account_id              BYTEA NOT NULL,
    units                   BIGINT NOT NULL,
    to_topup                BIGINT NOT NULL,
    to_allowance            BIGINT NOT NULL,
    expired                 BIGINT NOT NULL,
    forgiven                BIGINT NOT NULL,
    authority               TEXT NOT NULL,
    actor                   TEXT NOT NULL,
    reason                  TEXT NOT NULL,
    credited_at_floor_us    BIGINT NOT NULL,
    credited_at_submicro_ns SMALLINT NOT NULL,
    CONSTRAINT tollgate_usage_credits_amounts_nonneg
        CHECK (units >= 0 AND to_topup >= 0 AND to_allowance >= 0
               AND expired >= 0 AND forgiven >= 0),
    CONSTRAINT tollgate_usage_credits_amounts_add_up
        CHECK (units = to_topup::numeric + to_allowance + expired + forgiven),
    CONSTRAINT tollgate_usage_credits_one_funding_source
        CHECK (forgiven = 0 OR forgiven = units),
    CONSTRAINT tollgate_usage_credits_authority_known
        CHECK (authority IN ('Operator', 'Provisioner')),
    CONSTRAINT tollgate_usage_credits_actor_bounded
        CHECK (octet_length(actor) BETWEEN 1 AND 128),
    CONSTRAINT tollgate_usage_credits_reason_bounded
        CHECK (octet_length(reason) BETWEEN 1 AND 512),
    CONSTRAINT tollgate_usage_credits_instant_domain
        CHECK (credited_at_floor_us BETWEEN -377705023201000000 AND 253402207200999999
               AND credited_at_submicro_ns BETWEEN 0 AND 999)
);

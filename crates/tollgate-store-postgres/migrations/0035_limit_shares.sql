-- Fleet-scoped limit shares (#208).
--
-- An account whose limits are scoped to the fleet has its rate buckets and
-- in-flight ceiling divided between the instances serving it. Each row is one
-- instance's standing on one account: what is reserved for it, the demand it
-- last reported, when its grant lapses, and the number of the claim that
-- wrote it, which orders one instance's claims so that a delayed one arriving
-- after its successor changes nothing. The allocator keeps the reserved
-- amounts of an account's live rows within the account's limits, serialising
-- claims on one account with a transaction advisory lock rather than the
-- account row, so dividing limits never waits behind a lease allocation.
--
-- The expiry is an exact instant in the pair 0017 introduced for leases.
-- Rows are dropped once the grant policy's reclaim grace has run out; the
-- expiry index is what keeps that sweep from reading live rows.
--
-- No existing row changes and no existing reader or writer touches the table,
-- so an older server keeps running beside a migrated database.
--
-- Recovery: the table holds no ledger state. Dropping it returns every
-- instance to enforcing the limits its snapshot states, per instance.
--
--   DROP TABLE IF EXISTS tollgate_limit_shares;
--   DELETE FROM _sqlx_migrations WHERE version = 35;

CREATE TABLE tollgate_limit_shares (
    account_id BYTEA NOT NULL REFERENCES tollgate_accounts(account_id),
    holder_id BYTEA NOT NULL,
    limits_revision BIGINT NOT NULL CHECK (limits_revision >= 0),
    request_rate BIGINT NOT NULL CHECK (request_rate >= 0),
    request_burst BIGINT NOT NULL CHECK (request_burst >= 0),
    weighted_rate BIGINT NOT NULL CHECK (weighted_rate >= 0),
    weighted_burst BIGINT NOT NULL CHECK (weighted_burst >= 0),
    concurrency BIGINT NOT NULL CHECK (concurrency >= 0),
    demand_requests BIGINT NOT NULL CHECK (demand_requests >= 0),
    demand_weighted BIGINT NOT NULL CHECK (demand_weighted >= 0),
    demand_weighted_needed BIGINT NOT NULL CHECK (demand_weighted_needed >= 0),
    demand_concurrency BIGINT NOT NULL CHECK (demand_concurrency >= 0),
    claim_sequence BIGINT NOT NULL CHECK (claim_sequence >= 0),
    expires_at_us BIGINT NOT NULL,
    expires_at_submicro_ns SMALLINT NOT NULL
        CHECK (expires_at_submicro_ns >= 0 AND expires_at_submicro_ns < 1000),
    PRIMARY KEY (account_id, holder_id)
);

CREATE INDEX tollgate_limit_shares_holder ON tollgate_limit_shares (holder_id);
CREATE INDEX tollgate_limit_shares_expiry ON tollgate_limit_shares (expires_at_us);

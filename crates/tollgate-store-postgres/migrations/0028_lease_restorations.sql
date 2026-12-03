-- Restoring forfeited lease units (#141): the record of one restoration of one
-- lease whose remainder an expiry reclaim forfeited. This release creates the
-- table and writes to it only when an operator restores units.
--
-- The primary key is the lease, so a lease is restored at most once whatever
-- the writer does, and the foreign key means no restoration names a lease the
-- ledger does not hold. The lease's own `credited` column carries the effect:
-- it rises by the restored units, so usage reaching the lease afterwards finds
-- no capacity and is refused.
--
-- `units` is the remainder returned, split by where it went: back to the
-- top-up bucket, back to the current period's allowance, or into `expired`
-- because the period that funded the lease had closed. The text bounds are in
-- bytes; the instant uses the exact integer pair of 0017.
--
-- Locks: the foreign key takes SHARE ROW EXCLUSIVE on `tollgate_leases` to
-- install its triggers, which briefly delays lease writes. The new table is
-- empty, so nothing is scanned.
--
-- Compatibility and recovery: docs/USAGE_ACCOUNTING.md.

CREATE TABLE tollgate_lease_restorations (
    lease_id                 BYTEA PRIMARY KEY
        REFERENCES tollgate_leases (lease_id),
    account_id               BYTEA NOT NULL,
    units                    BIGINT NOT NULL,
    to_topup                 BIGINT NOT NULL,
    to_allowance             BIGINT NOT NULL,
    expired                  BIGINT NOT NULL,
    actor                    TEXT NOT NULL,
    reason                   TEXT NOT NULL,
    restored_at_floor_us     BIGINT NOT NULL,
    restored_at_submicro_ns  SMALLINT NOT NULL,
    CONSTRAINT tollgate_lease_restorations_amounts_nonneg
        CHECK (units > 0 AND to_topup >= 0 AND to_allowance >= 0 AND expired >= 0),
    CONSTRAINT tollgate_lease_restorations_amounts_add_up
        CHECK (units = to_topup::numeric + to_allowance + expired),
    CONSTRAINT tollgate_lease_restorations_actor_bounded
        CHECK (octet_length(actor) BETWEEN 1 AND 128),
    CONSTRAINT tollgate_lease_restorations_reason_bounded
        CHECK (octet_length(reason) BETWEEN 1 AND 512),
    CONSTRAINT tollgate_lease_restorations_instant_domain
        CHECK (restored_at_floor_us BETWEEN -377705023201000000 AND 253402207200999999
               AND restored_at_submicro_ns BETWEEN 0 AND 999)
);

-- no-transaction
-- Restoring forfeited units (#141) sweeps one account's reclaimed leases by
-- expiry. Nothing indexed that: `tollgate_leases_account_active` covers only
-- active leases (state 0) and the expiry index only the sweep's own. Without
-- this, the sweep would read the whole table.
--
-- Partial on `state = 2` (settled by expiry reclaim) and on the columns that
-- never change once a lease is settled, so an ingest raising `used` on a
-- straggler does not make the update non-HOT or touch this index. A restored
-- lease stays in it; the sweep filters it out by its restoration row.
--
-- CONCURRENTLY, for the reason 0005 states: the table is unbounded, and a plain
-- CREATE INDEX blocks lease writes for its whole duration.
--
-- Deliberately NOT `IF NOT EXISTS`, as in 0005. Recovery, if this migration
-- fails: check
--     SELECT indisvalid FROM pg_index
--      WHERE indexrelid = 'tollgate_leases_account_forfeited'::regclass;
-- and if it is false, `DROP INDEX tollgate_leases_account_forfeited;` before
-- re-running. Dropping it is always safe: only query cost depends on it.
CREATE INDEX CONCURRENTLY tollgate_leases_account_forfeited
    ON tollgate_leases (account_id, expires_at_floor_us, expires_at_submicro_ns, lease_id)
    WHERE state = 2;

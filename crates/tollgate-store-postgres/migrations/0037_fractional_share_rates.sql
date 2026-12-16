-- Keep whole reservation ceilings for readers predating fractional rates.
-- Only a matching sequence certifies the extra columns. A legacy writer
-- advances claim_sequence without updating them, just as for 0036.
ALTER TABLE tollgate_limit_shares
    ADD COLUMN rate_sequence BIGINT,
    ADD COLUMN request_ticks BIGINT CHECK (request_ticks >= 0),
    ADD COLUMN weighted_ticks BIGINT CHECK (weighted_ticks >= 0),
    ADD COLUMN demand_request_ticks BIGINT CHECK (demand_request_ticks >= 0),
    ADD COLUMN demand_weighted_ticks BIGINT CHECK (demand_weighted_ticks >= 0);

-- Upgrade allocators before clients. Drain fractional clients before
-- downgrading allocators. Keep the schema and migration history in place.

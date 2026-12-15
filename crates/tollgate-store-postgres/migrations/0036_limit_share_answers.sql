-- Preserve the actual answer separately from the reservation held during
-- shrink. Older writers leave no matching answer for their new sequences.
-- Such rows remain reserved and can be renewed by a fresh claim.
ALTER TABLE tollgate_limit_shares
    ADD COLUMN answer_sequence BIGINT,
    ADD COLUMN answer JSONB;

-- Correction to 0035: before retiring shares, revert every fleet account
-- to instance scope and confirm propagation to all serving instances.
-- Keep the schema and migration history in place. See docs/FLEET_LIMITS.md.

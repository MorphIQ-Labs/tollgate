-- Operator holds (#186): whether an operator has set a provisioned account's
-- capacity class, its budget schedule, or any of its credential policies.
--
-- A provisioner may set a class its identity lists, a budget within its
-- ceiling, and an approved policy for a credential of an account it created,
-- but never over what an operator set: an operator who moves an account to
-- `BestEffort`, lowers its allowance, or publishes or withdraws one of its
-- credential policies must not see the next plan sync undo it. Each flag is set
-- by every operator write of its value, never cleared, and read under the
-- account row's lock, which orders it against that write:
--
-- * `capacity_class_held`, `budget_held`: a provisioner may repeat the held
--   value, which changes nothing, but not change it.
-- * `key_policy_held`: covers every credential of the account, those issued
--   later included, so revoking and reissuing a key does not escape it. A
--   provisioner may still issue and revoke credentials; their policies are the
--   operator's. Withdrawing an already withdrawn policy stays a no-op. A
--   policy's account here is its credential's, which a provisioner's write is
--   checked against, not the account a principal-route snapshot names.
--
-- Booleans with a constant default rather than an author column: the default
-- is the right reading for every row a server predating this migration
-- inserts (it records no hold, so nothing is held), and a data-only restore
-- keeps whatever it replays. No trigger is needed for either.
--
-- Existing rows. Nothing is held, except what the database can tell an
-- operator set:
-- * a provisioner's account at `Assured`: before #186 a provisioner could set
--   only `BestEffort`, so an operator promoted it;
-- * a provisioner's account with a credential whose policy, live or
--   withdrawn, is `Elastic`, names another account, or states no `key_id`: a
--   provisioner may publish only `Strict` policy (#39, #43), only for its
--   credential's own account, and only through the credential's route, which
--   refuses a snapshot not stating it; a policy stating none came through an
--   operator's principal route. `enforcement_mode` is serde's externally
--   tagged enum in the stored document, `"Strict"` or
--   `{"Elastic": {"overage_cap": n}}`, so the key test below is exact; an
--   unstated `key_id` is stored as JSON `null`.
-- An operator's earlier demotion, schedule or `Strict` policy on a
-- provisioned account cannot be told apart and reads as unheld. Re-issuing
-- it as an operator sets the flag; a policy is re-issued at a generation
-- above the stored one, or withdrawn, because an operator publication at or
-- below the stored generation writes nothing. CONTROL_PLANE_SECURITY.md gives
-- the procedure and the audit events that find these.
--
-- Locks: `ADD COLUMN ... DEFAULT` does not rewrite the table, but the
-- migration's transaction holds ACCESS EXCLUSIVE on `tollgate_accounts` from
-- the ALTER until commit, through the two UPDATEs, which read every
-- provisioned account and its credentials' snapshots; account reads and
-- writes wait.
--
-- Compatibility: additive and forward-only. A server predating it neither
-- reads nor writes the flags, so it neither enforces the holds nor records an
-- operator's change through it; re-issue such changes once every server runs
-- this version.
--
-- Recovery: reversible.
--
--   ALTER TABLE tollgate_accounts
--       DROP COLUMN IF EXISTS capacity_class_held,
--       DROP COLUMN IF EXISTS budget_held,
--       DROP COLUMN IF EXISTS key_policy_held;
--   DELETE FROM _sqlx_migrations WHERE version = 31;
--
-- Dropping them forgets which values an operator set; classes, schedules,
-- policies, balances and usage are untouched.

ALTER TABLE tollgate_accounts
    ADD COLUMN capacity_class_held BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN budget_held BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN key_policy_held BOOLEAN NOT NULL DEFAULT FALSE;

UPDATE tollgate_accounts
    SET capacity_class_held = TRUE
    WHERE origin = 'Provisioner' AND capacity_class = 'Assured';

UPDATE tollgate_accounts AS a
    SET key_policy_held = TRUE
    WHERE a.origin = 'Provisioner'
      AND EXISTS (
          SELECT 1 FROM tollgate_credential_keys AS k
          JOIN tollgate_snapshots AS s USING (principal)
          WHERE k.account_id = a.account_id
            AND (s.snapshot -> 'enforcement_mode' -> 'Elastic' IS NOT NULL
                 OR s.account_id IS DISTINCT FROM k.account_id
                 OR s.snapshot ->> 'key_id' IS NULL));

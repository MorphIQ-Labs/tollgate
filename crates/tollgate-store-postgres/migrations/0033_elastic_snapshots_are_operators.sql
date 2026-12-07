-- An `Elastic` key policy is an operator's (#186).
--
-- 0032 attributed every existing snapshot of a provisioner's account's
-- credential to the provisioner, and its insert trigger reads a snapshot an
-- earlier server writes the same way. One kind of snapshot can be told apart:
-- a provisioner may publish only `Strict` policy (#39, #43), so a stored
-- `Elastic` one, which extends unfunded credit, was published by an operator.
-- Attributing it to the provisioner would let the next plan sync replace or
-- withdraw a policy the operator chose, which is the outcome the hold exists
-- to prevent. This is the reasoning 0031 applies to an `Assured` class.
--
-- 1. Existing rows. Every `Elastic` snapshot attributed to the provisioner
--    becomes the operator's. `enforcement_mode` is serde's externally tagged
--    enum inside the stored document: `"Strict"`, or
--    `{"Elastic": {"overage_cap": n}}`, so the key test below is exact. A
--    document with no mode decodes as `Strict` and is left alone.
--
-- 2. Rows an earlier server inserts. 0032's trigger fills an omitted author;
--    it now reads an `Elastic` document as the operator's first. A row a
--    current binary writes states its author, which the trigger keeps.
--
-- No column, constraint or index changes. Locks: the UPDATE row-locks only
-- the `Elastic` snapshots it re-attributes, until the migration commits, and
-- writes to those rows wait; it reads every snapshot row to find them.
-- Replacing the function takes no table lock.
--
-- Compatibility: as 0032. An earlier server neither reads nor writes the
-- author, so an `Elastic` policy an operator republishes through one over a
-- provisioner's keeps the provisioner's author; re-issue it once every server
-- runs this version.
--
-- Recovery: restore 0032's function, below, and delete this version from
-- `_sqlx_migrations`. The re-attributed rows stay the operator's, which grants
-- a provisioner nothing.
--
--   CREATE OR REPLACE FUNCTION tollgate_snapshot_published_by_default()
--       RETURNS trigger LANGUAGE plpgsql AS $$
--   BEGIN
--       IF NEW.published_by IS NULL THEN
--           NEW.published_by := CASE
--               WHEN EXISTS (
--                   SELECT 1
--                   FROM tollgate_credential_keys AS k
--                   JOIN tollgate_accounts AS a ON a.account_id = k.account_id
--                   WHERE k.principal = NEW.principal AND a.origin = 'Provisioner'
--               ) THEN 'Provisioner'
--               ELSE 'Operator'
--           END;
--       END IF;
--       RETURN NEW;
--   END;
--   $$;
--   DELETE FROM _sqlx_migrations WHERE version = 33;

UPDATE tollgate_snapshots
    SET published_by = 'Operator'
    WHERE published_by = 'Provisioner'
      AND snapshot -> 'enforcement_mode' -> 'Elastic' IS NOT NULL;

CREATE OR REPLACE FUNCTION tollgate_snapshot_published_by_default() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.published_by IS NULL THEN
        NEW.published_by := CASE
            WHEN NEW.snapshot -> 'enforcement_mode' -> 'Elastic' IS NOT NULL
                THEN 'Operator'
            WHEN EXISTS (
                SELECT 1
                FROM tollgate_credential_keys AS k
                JOIN tollgate_accounts AS a ON a.account_id = k.account_id
                WHERE k.principal = NEW.principal AND a.origin = 'Provisioner'
            ) THEN 'Provisioner'
            ELSE 'Operator'
        END;
    END IF;
    RETURN NEW;
END;
$$;

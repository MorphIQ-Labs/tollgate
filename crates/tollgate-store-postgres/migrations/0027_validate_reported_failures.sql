-- Separate from adding the constraints: VALIDATE CONSTRAINT takes SHARE UPDATE
-- EXCLUSIVE, allowing reads and writes during the scan of usage history. No
-- existing row can violate either: the column is new and the authority list
-- only grew.

ALTER TABLE tollgate_usage_events
    VALIDATE CONSTRAINT tollgate_usage_events_failure_code_domain;

ALTER TABLE tollgate_usage_credits
    VALIDATE CONSTRAINT tollgate_usage_credits_authority_known;

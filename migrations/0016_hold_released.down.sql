-- Reverses 0016. A RELEASED outcome has no value in the old vocabulary, so it
-- goes back to NULL (with its instant, hold_outcome_has_settled_at). Those rows
-- read as releases still to do again; nothing in the old schema selects them,
-- and order-management's release is idempotent if a newer binary returns.
DROP INDEX IF EXISTS network_orders_unreleased_holds;
ALTER TABLE network_orders DROP COLUMN IF EXISTS hold_release_attempted_at;

UPDATE network_orders SET hold_outcome = NULL, hold_settled_at = NULL WHERE hold_outcome = 'RELEASED';

ALTER TABLE network_orders DROP CONSTRAINT hold_outcome_vocabulary;
ALTER TABLE network_orders ADD CONSTRAINT hold_outcome_vocabulary
    CHECK (hold_outcome IS NULL OR hold_outcome IN ('CANCELLED', 'ALREADY_RELEASED'));

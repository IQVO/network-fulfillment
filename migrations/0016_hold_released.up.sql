-- ADR 0039 (amends ADR 0024): the release of a committed order's hold is
-- retried until order-management confirms it.
--
-- ReconcileSubmittedOrders saves an order ACKNOWLEDGED and only then asks
-- order-management to release its hold. When that call failed the order was no
-- longer SUBMITTED, the orphaned-hold sweep never selects a committed order, and
-- hold_outcome had no value for "released", so nothing ever looked at the hold
-- again. RELEASED records the confirmed release; a NULL outcome on an
-- ACKNOWLEDGED or CONFIRMED order is now a release still to do.
ALTER TABLE network_orders DROP CONSTRAINT hold_outcome_vocabulary;
ALTER TABLE network_orders ADD CONSTRAINT hold_outcome_vocabulary
    CHECK (hold_outcome IS NULL OR hold_outcome IN ('CANCELLED', 'ALREADY_RELEASED', 'RELEASED'));

-- The release pass's candidates (ListUnreleasedHolds): a recorded, unsettled
-- hold on a committed order. Partial, so it stays small once the first passes
-- have released the rows that predate this migration.
CREATE INDEX network_orders_unreleased_holds
    ON network_orders (acknowledge_by)
    WHERE local_order_id IS NOT NULL
      AND hold_outcome IS NULL
      AND state IN ('ACKNOWLEDGED', 'CONFIRMED');

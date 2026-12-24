-- Migration 102 — a Stripe event is "in work" until its work is finished.
--
-- in_work_since is set when a delivery takes the event and cleared when the
-- work is finished. NULL means done, so every row that is already here counts
-- as done, and so does a row written by the program that runs before this one.
-- A mark older than webhook.EventTakeoverAfter was left by an invocation that
-- is gone, and the next delivery takes it (MarkEventInWork).

ALTER TABLE ms_billing.webhook_events_processed
    ADD COLUMN IF NOT EXISTS in_work_since TIMESTAMPTZ;

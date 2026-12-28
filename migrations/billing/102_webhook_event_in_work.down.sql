ALTER TABLE ms_billing.webhook_events_processed
    DROP COLUMN IF EXISTS in_work_since;

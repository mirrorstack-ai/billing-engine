-- 099 down: drop the mark. A set-aside row stays at 0 and reads like any other
-- zero line, the only thing the pre-099 code knows.
ALTER TABLE ms_billing.usage_aggregates
    DROP COLUMN IF EXISTS set_aside;

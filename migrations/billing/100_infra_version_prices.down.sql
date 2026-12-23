-- Reverses 100. Lossy: usage of an older version is priced from the live row
-- again at the next rollup.
DROP INDEX IF EXISTS ms_billing.usage_events_module_version_idx;
DROP TABLE IF EXISTS ms_billing.infra_version_prices;

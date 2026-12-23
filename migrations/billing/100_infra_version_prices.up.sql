-- Migration 100 — the infra prices of each module version, stored with the
-- version (billing-engine#219).
--
-- metric_definitions holds ONE live price per (module, infra metric), and every
-- publish rewrites it. 044 gave a module's own meters a price per version; this
-- table does the same for infra.* / platform.*, so usage of a version keeps the
-- price of that version whatever is published later.
--
-- unit_price_micros NULL = the version set no price of its own: its usage takes
-- the platform default. NULL and not a copy of the default, so a module that
-- never publishes again still follows a change of the platform price.
--
-- ADDITIVE ONLY. No backfill: the next publish of a module first stores the
-- live prices for the versions it already has (SyncInfraPriceOverrides), and
-- until then the live row still holds exactly those prices.
CREATE TABLE IF NOT EXISTS ms_billing.infra_version_prices (
    module_id         UUID        NOT NULL,
    module_version    TEXT        NOT NULL CHECK (module_version <> ''),
    metric            TEXT        NOT NULL,
    unit_price_micros BIGINT      NULL CHECK (unit_price_micros >= 0),
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (module_id, module_version, metric)
);

COMMENT ON TABLE ms_billing.infra_version_prices IS
    'Migration 100: the raw infra price each module version was recorded with. NULL price = platform default. Fixed from the first use of the version.';

-- A publish asks which versions of ONE module have usage. Every other index on
-- the ledger leads with the app or the account.
CREATE INDEX IF NOT EXISTS usage_events_module_version_idx
    ON ms_billing.usage_events (module_id, module_version)
    WHERE module_version <> '';

-- Rows are inserted, or removed before first use; never edited in place.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'billing_svc') THEN
        EXECUTE 'GRANT SELECT, INSERT, DELETE ON ms_billing.infra_version_prices TO billing_svc';
        EXECUTE 'REVOKE UPDATE ON ms_billing.infra_version_prices FROM billing_svc';
    END IF;
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'billing_ro') THEN
        EXECUTE 'GRANT SELECT ON ms_billing.infra_version_prices TO billing_ro';
    END IF;
END
$$;

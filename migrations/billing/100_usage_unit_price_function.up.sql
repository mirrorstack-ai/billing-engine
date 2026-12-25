-- Migration 100 — the unit price of a usage line, as a SQL function.
--
-- It resolves a price in the same order as MetricPriceMicros
-- (internal/account/cycle/store.go), which the daily run charges by. A change
-- to one is a change to both; TestUsageUnitPriceMicros_MatchesDailyRun asks
-- both and compares.
--
-- Nothing calls it yet. It never returns NULL: a line with no price is 0. That
-- includes a task GPU line with no model price, where the daily run stops with
-- an error instead; such an event is already refused when it is recorded.
--
-- The body reads the arguments as $1..$4: three of them share a name with a
-- column, and inside a SQL function the column would win.

CREATE OR REPLACE FUNCTION ms_billing.usage_unit_price_micros(
    module_id      uuid,
    metric         text,
    model          text,
    module_version text
) RETURNS bigint
LANGUAGE sql STABLE
AS $$
    SELECT COALESCE(
        CASE
            -- A task GPU line has its exact model price and nothing else.
            WHEN $2 = 'infra.task.gpu.hours' THEN
                (SELECT p.unit_price_micros
                   FROM ms_billing.metric_model_prices p
                  WHERE p.metric = $2 AND p.model = $3)
            ELSE COALESCE(
                -- The price published with this module version.
                (SELECT v.unit_price_micros
                   FROM ms_billing.metric_version_prices v
                  WHERE $4 <> '' AND v.module_id = $1 AND v.metric = $2 AND v.module_version = $4),
                -- The price of this model. A retired row keeps its last price.
                (SELECT p.unit_price_micros
                   FROM ms_billing.metric_model_prices p
                  WHERE $3 <> '' AND p.metric = $2 AND p.model = $3),
                -- The module's own row. Without a price it is 0 and ends the search.
                (SELECT COALESCE(d.unit_price_micros, 0)
                   FROM ms_billing.metric_definitions d
                  WHERE d.module_id = $1 AND d.metric = $2),
                -- No own row: the platform's row, for infra.* and platform.* only.
                (SELECT d.unit_price_micros
                   FROM ms_billing.metric_definitions d
                  WHERE d.module_id = '00000000-0000-0000-0000-000000000000'
                    AND d.metric = $2
                    AND (starts_with($2, 'infra.') OR starts_with($2, 'platform.')))
            )
        END,
        0)
$$;

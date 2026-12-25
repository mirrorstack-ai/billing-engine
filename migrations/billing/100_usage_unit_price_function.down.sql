-- Reverses migration 100. Nothing calls the function, so there is nothing to
-- restore.

DROP FUNCTION IF EXISTS ms_billing.usage_unit_price_micros(uuid, text, text, text);

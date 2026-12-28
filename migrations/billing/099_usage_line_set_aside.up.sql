-- 099: the mark on a usage line that was set aside instead of billed.
--
-- The rollup prices every usage line of an account's closed period. A line
-- whose amount is outside what the engine can bill is stored with
-- raw_cost_micros = 0 and charged_micros = 0, and the account's other lines are
-- billed as usual (internal/account/cycle.RollupPeriod). Without this column
-- such a row reads exactly like a line that really costs nothing. set_aside is
-- what tells the two apart, for a person who looks at the bill later and for
-- any query that lists the lines still waiting for a look:
--
--   SELECT * FROM ms_billing.usage_aggregates WHERE set_aside AND NOT dev_served;
--
-- (A dev_served line is a developer's tunnel test and is never charged, marked
-- or not.)
--
-- The amount of such a line, in micros, once the right quantity is known:
--
--   quantity x unit_price_micros x customer_markup_num / customer_markup_den
--
-- and for kind = 'peak' also x active_seconds / (period_days x 86400). All but
-- the right quantity are on the row.
--
-- When the period's bill is final, the line can only be charged by hand. The
-- mark then stays: it says the line was not on the normal bill, not that it is
-- still unpaid. So the hand-made invoice carries the row's id in its metadata as
-- usage_line, and whoever charges a line searches the invoices for that id
-- first. An id that is found is already charged.
--
-- 098 is taken by an open pull request (infra sync watermarks); gaps in the
-- numbering are tolerated (migrations/billing/README.md).
--
-- Expand-only: one defaulted column. Existing rows read false, which is what
-- they are, and an INSERT that omits the column (a binary built before this
-- migration; sqlc spells the column list out) still writes false. Adding a NOT
-- NULL column with a constant default is metadata-only on Postgres 11+. It must
-- be applied BEFORE the billing-cycle binary that writes it.
ALTER TABLE ms_billing.usage_aggregates
    ADD COLUMN IF NOT EXISTS set_aside BOOLEAN NOT NULL DEFAULT false;

COMMENT ON COLUMN ms_billing.usage_aggregates.set_aside IS
    'true = the rollup could not bill this line (its amount is out of range) and stored it at 0 so the rest of the account''s bill goes out. false = priced normally, including a line that really costs 0.';

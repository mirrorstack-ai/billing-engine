-- Queries backing internal/account/webhook.pgxStore (the Stripe webhook
-- side-effect surface). All operate on the ms_billing schema.

-- MarkEventInWork takes an event for one delivery: a new event, or one whose
-- "in work" mark is older than takeover_seconds. It is one statement, so of two
-- deliveries only one gets it. 1 row → this delivery runs the event; 0 rows →
-- it is done, or another delivery holds it (EventIsDone tells which).
-- name: MarkEventInWork :execrows
INSERT INTO ms_billing.webhook_events_processed AS e (event_id, event_type, in_work_since)
VALUES (sqlc.arg(event_id), sqlc.arg(event_type), now())
ON CONFLICT (event_id) DO UPDATE SET in_work_since = now()
WHERE e.in_work_since < now() - make_interval(secs => sqlc.arg(takeover_seconds)::float8);

-- EventIsDone tells whether the work of a recorded event is finished.
-- name: EventIsDone :one
SELECT (in_work_since IS NULL)::boolean AS done
FROM ms_billing.webhook_events_processed
WHERE event_id = $1;

-- MarkEventDone records that the work of an event is finished.
-- name: MarkEventDone :exec
UPDATE ms_billing.webhook_events_processed SET in_work_since = NULL WHERE event_id = $1;

-- UnmarkEventProcessed deletes the idempotency row for an event so Stripe's
-- redelivery of the same event_id re-enters the handler instead of being
-- held back. The router calls this ONLY when dispatch returned a 5xx (the side
-- effect did not complete), so that the next delivery can run at once instead
-- of after the takeover time. Every handler's writes are replay-idempotent, so
-- re-running on redelivery is safe.
-- name: UnmarkEventProcessed :exec
DELETE FROM ms_billing.webhook_events_processed WHERE event_id = $1;

-- TouchAccountByStripeCustomer bumps updated_at for the account matching
-- a Stripe customer. :execrows → >0 means found.
-- name: TouchAccountByStripeCustomer :execrows
UPDATE ms_billing.accounts SET updated_at = now() WHERE stripe_customer_id = $1;

-- SetDefaultPaymentMethodByCustomer marks one PM as default and unmarks
-- all others for the account in a single UPDATE. Empty defaultStripePMID
-- ($2) clears the flag everywhere (no row equals '').
-- name: SetDefaultPaymentMethodByCustomer :exec
UPDATE ms_billing.payment_methods_mirror
SET is_default = (stripe_payment_method_id = $2)
WHERE account_id = (
    SELECT id FROM ms_billing.accounts WHERE stripe_customer_id = $1
)
AND deleted_at IS NULL;

-- InsertPaymentMethod mirrors a Stripe PM into payment_methods_mirror.
-- First active card on the account becomes the default (NOT EXISTS).
-- Skips when an active row already shares brand/last4/exp (best-effort
-- insert-time dedupe). fingerprint stored via NULLIF($7,''). RETURNING
-- is_default lets the Go layer sync an advisory first-card default to Stripe.
-- The lifecycle predicate takes the shared retirement barrier and then reads
-- the post-wait tombstone state. A late attach for a retired organization is
-- therefore an acknowledged no-op, not a trigger error and never a card
-- resurrection. The final SELECT always returns one outcome row so the router
-- can stop before Stripe-default, activation, add-card, and notification work.
--
-- is_default on INSERT is ADVISORY (the first-card auto-default feature
-- from #14): it gives a brand-new account a usable default without an
-- explicit choice. It is NOT authoritative — customer.updated →
-- SetDefaultPaymentMethodByCustomer is the single source of truth for
-- which PM is default. This INSERT-time value matches #14's raw
-- InsertPaymentMethod exactly (NOT EXISTS over non-soft-deleted rows);
-- do not "promote" it to authoritative here.
-- name: InsertPaymentMethod :one
WITH acct AS MATERIALIZED (
    SELECT account.id,
           ms_billing.account_org_billing_active_after_shared_lock(account.id)
               AS billing_active
    FROM ms_billing.accounts account
    WHERE account.stripe_customer_id = $1
), inserted AS (
    INSERT INTO ms_billing.payment_methods_mirror
        (account_id, stripe_payment_method_id, brand, last4, exp_month, exp_year, is_default, fingerprint, card_country)
    SELECT acct.id, $2, $3, $4, $5, $6,
        -- ADVISORY first-card default (see header). Authoritative default is
        -- set by customer.updated → SetDefaultPaymentMethodByCustomer.
        NOT EXISTS (
            SELECT 1 FROM ms_billing.payment_methods_mirror p
            WHERE p.account_id = acct.id AND p.deleted_at IS NULL
        ),
        NULLIF($7, ''),
        -- Issuing country (migration 074) — the tax-estimate jurisdiction
        -- signal; '' (non-card / unknown) becomes NULL = not configured.
        NULLIF($8, '')
    FROM acct
    WHERE acct.billing_active
      AND NOT EXISTS (
        SELECT 1 FROM ms_billing.payment_methods_mirror p2
        WHERE p2.account_id = acct.id
          AND p2.deleted_at IS NULL
          AND p2.brand = $3
          AND p2.last4 = $4
          AND p2.exp_month = $5
          AND p2.exp_year = $6
    )
    ON CONFLICT (stripe_payment_method_id) DO NOTHING
    RETURNING account_id, is_default
)
SELECT EXISTS (SELECT 1 FROM acct)::boolean AS account_found,
       COALESCE((SELECT NOT billing_active FROM acct), false)::boolean AS retired,
       COALESCE(
           (SELECT is_default FROM inserted),
           (
               SELECT mirror.is_default
               FROM ms_billing.payment_methods_mirror mirror
               JOIN acct ON acct.id = mirror.account_id
               WHERE acct.billing_active
                 AND mirror.stripe_payment_method_id = $2
                 AND mirror.deleted_at IS NULL
           ),
           false
       )::boolean AS became_default;

-- AccountExistsByStripeCustomer disambiguates a 0-row InsertPaymentMethod
-- (drift vs ON CONFLICT/dedupe no-op).
-- name: AccountExistsByStripeCustomer :one
SELECT EXISTS (SELECT 1 FROM ms_billing.accounts WHERE stripe_customer_id = $1) AS account_exists;

-- MirrorDefaultByStripePM reads the advisory is_default flag of the ACTIVE mirror
-- row for a Stripe PM id. It backstops InsertPaymentMethod's 0-row path
-- (ON CONFLICT redelivery of payment_method.attached): re-deriving becameDefault
-- from the persisted row — instead of hard-coding false — lets a redelivered
-- attach re-issue the idempotent Stripe SetDefaultPaymentMethod after a prior
-- setter failure returned 500. Keyed on the PM id (not the customer), so a dedupe
-- skip (a DIFFERENT pm id already covers this card) or a detached row yields
-- pgx.ErrNoRows → the Go layer treats that as becameDefault=false (this pm id was
-- never mirrored, so there is nothing to sync). Safe against stale replays: a later
-- user default change flips this row's is_default to false via
-- customer.updated → SetDefaultPaymentMethodByCustomer, so an old attach redelivery
-- then reports false and never clobbers the newer choice.
-- name: MirrorDefaultByStripePM :one
SELECT is_default
FROM ms_billing.payment_methods_mirror
WHERE stripe_payment_method_id = $1 AND deleted_at IS NULL;

-- StampAccountActivated freezes the billing-period ANCHOR (migration 025): the
-- UTC instant the account bound its FIRST credit card. Called from
-- payment_method.attached — the moment Stripe CONFIRMS the card is bound, not the
-- synchronous StartAddPaymentMethod call. The `WHERE activated_at IS NULL` guard
-- makes it FIRST-BIND-WINS and idempotent: a detach + re-add (which mints a fresh
-- pm_* and would move a MIN(attached_at)-derived anchor) never regresses the
-- already-frozen anchor, and a webhook retry is a no-op. Resolved by
-- stripe_customer_id (the same key InsertPaymentMethod uses); a missing account is
-- a no-op (0 rows) that the handler treats as drift, exactly like the mirror
-- insert. RETURNING lets the Go layer atomically rewindow any v2 observations
-- admitted before first activation, then log a first-time activation.
-- name: StampAccountActivated :one
UPDATE ms_billing.accounts
SET activated_at = now()
WHERE stripe_customer_id = $1
  AND activated_at IS NULL
  AND ms_billing.account_org_billing_active_after_shared_lock(id)
RETURNING id, activated_at;

-- SoftDeletePaymentMethod marks a mirror row deleted by Stripe PM id.
-- :execrows → >0 means found.
-- name: SoftDeletePaymentMethod :execrows
UPDATE ms_billing.payment_methods_mirror
SET deleted_at = now()
WHERE stripe_payment_method_id = $1 AND deleted_at IS NULL;

-- SetAddCardRequestStripePM stamps the resolved Stripe PM id onto a
-- still-pending request row matched by setup_intent_id.
-- name: SetAddCardRequestStripePM :exec
UPDATE ms_billing.add_card_requests
SET stripe_pm_id = $2
WHERE setup_intent_id = $1 AND status = 'pending';

-- FailAddCardRequestBySetupIntent is setup_intent.setup_failed's terminal
-- write (billing-engine#215): the still-pending request keyed by the
-- SetupIntent becomes 'failed' with the Stripe reason and resolved_at=now().
-- The same partial index as SetAddCardRequestStripePM covers it. :execrows so
-- the handler can tell a real transition (1) from a no-op (0): the row already
-- resolved through the succeeded/attached path (Stripe can deliver a stale
-- setup_failed after a retried confirmation succeeded — the success stands),
-- or the SetupIntent was created outside StartAddPaymentMethod (no row).
-- name: FailAddCardRequestBySetupIntent :execrows
UPDATE ms_billing.add_card_requests
SET status       = 'failed',
    failure_code = NULLIF(@failure_code::text, ''),
    resolved_at  = now()
WHERE setup_intent_id = @setup_intent_id::text AND status = 'pending';

-- MirrorRowByStripePM looks up a just-mirrored row by Stripe PM id, for
-- the resolve transaction (step 1). fingerprint is nullable.
-- `AND deleted_at IS NULL` guards the resolve anchor: a soft-deleted
-- mirror row (e.g. detached then a stale attached/setup_intent event
-- replays) must never become the row the request resolves against.
-- name: MirrorRowByStripePM :one
SELECT id, account_id, fingerprint
FROM ms_billing.payment_methods_mirror
WHERE stripe_payment_method_id = $1 AND deleted_at IS NULL;

-- DuplicateFingerprintPM probes for ANOTHER active mirror row on the same
-- account with the same fingerprint (resolve transaction step 2).
-- name: DuplicateFingerprintPM :one
SELECT id
FROM ms_billing.payment_methods_mirror
WHERE account_id = $1
  AND fingerprint = $2
  AND id <> $3
  AND deleted_at IS NULL
LIMIT 1;

-- SoftDeleteMirrorByID soft-deletes the just-mirrored duplicate row by id
-- (resolve transaction step 3).
-- name: SoftDeleteMirrorByID :exec
UPDATE ms_billing.payment_methods_mirror
SET deleted_at = now()
WHERE id = $1 AND deleted_at IS NULL;

-- ResolveAddCardRequest is the terminal resolve (step 4): set status +
-- payment_method_id + resolved_at on the still-pending request matched by
-- stripe_pm_id. $2 is cast to the enum type.
-- name: ResolveAddCardRequest :exec
UPDATE ms_billing.add_card_requests
SET status = $2::ms_billing.add_card_request_status,
    payment_method_id = $3,
    resolved_at = now()
WHERE stripe_pm_id = $1 AND status = 'pending';

-- ApplyInvoiceStatus reconciles a Stripe invoice.* event onto the mirror row
-- keyed by stripe_invoice_id. It updates status + amount_paid + amount_due
-- plus the PRESENTMENT columns below (period_start/end + currency belong to
-- the charge spine's UpsertInvoice and must not be clobbered by a webhook).
-- updated_at is trigger-maintained.
--
-- Presentment enrichment (migration 026): number / hosted_invoice_url /
-- invoice_pdf are Stripe-assigned at FINALIZATION and immutable afterwards, so
-- they ride every finalized-and-later event payload and are absent before
-- that. Each lands upsert-style via COALESCE(NULLIF(new, ''), old): a
-- non-empty value overwrites, an empty one KEEPS the stored value — an event
-- that predates finalization (or a sparse replay) can never clear an
-- already-enriched column back to NULL.
--
-- Out-of-order + at-least-once safety: Stripe delivers webhooks at-least-once
-- and NOT in guaranteed order, so a late invoice.finalized (open) can arrive
-- after invoice.paid (paid). The WHERE guard enforces a MONOTONIC status
-- transition via a rank ladder — draft(0) < open(1) < void/uncollectible(2) <
-- paid(3) — so the row's status can only move forward. The new status's rank
-- must be strictly greater than the current rank (a forward transition), with
-- one exception: an identical re-apply of the SAME status is allowed through so
-- a replayed paid can refresh amount_paid/amount_due idempotently.
--
-- paid outranks void/uncollectible (rank 3 vs 2) DELIBERATELY: paying an
-- invoice that Stripe already marked uncollectible (the customer settles it on
-- the hosted page) transitions it uncollectible→paid, which MUST land so the
-- delinquency signal clears and the collection relax + service-block cure run
-- off the invoice.paid handler. Ranking paid at 2 (its old value) rejected that
-- transition (2 > 2 false) and trapped a paying customer in delinquent/blocked
-- state forever. void/uncollectible stay at 2 and so still cannot overwrite a
-- paid(3) row (2 > 3 false; the equal-rank branch requires status equality), and
-- Stripe never emits void/uncollectible AFTER a real payment — so terminal-once-
-- paid still holds while the genuine recovery is no longer blocked. The CASE
-- ladder is inline (not a stored ENUM) so a new Stripe status maps to the bottom
-- rung (-1) and can never silently regress a known terminal state.
--
-- :execrows → >0 means the row existed AND the guard let the update through; 0
-- means either no mirror row (drift: the charge spine's UpsertInvoice hasn't
-- run, or the invoice was created out-of-band) OR the guard rejected a stale /
-- regressing event. Both are safe no-ops the Go layer logs as drift_warning,
-- never an error.
-- name: ApplyInvoiceStatus :execrows
UPDATE ms_billing.invoices AS i
SET status             = @status,
    amount_paid        = @amount_paid,
    amount_due         = @amount_due,
    number             = COALESCE(NULLIF(@number::text, ''), i.number),
    hosted_invoice_url = COALESCE(NULLIF(@hosted_invoice_url::text, ''), i.hosted_invoice_url),
    invoice_pdf        = COALESCE(NULLIF(@invoice_pdf::text, ''), i.invoice_pdf)
WHERE i.stripe_invoice_id = @stripe_invoice_id
  AND (
        -- forward transition: incoming rank strictly above the stored rank …
        (CASE @status::text
            WHEN 'draft' THEN 0 WHEN 'open' THEN 1
            WHEN 'void' THEN 2 WHEN 'uncollectible' THEN 2 WHEN 'paid' THEN 3
            ELSE -1 END)
        >
        (CASE i.status
            WHEN 'draft' THEN 0 WHEN 'open' THEN 1
            WHEN 'void' THEN 2 WHEN 'uncollectible' THEN 2 WHEN 'paid' THEN 3
            ELSE -1 END)
        -- … OR an identical re-apply (idempotent amount refresh on replay).
        OR i.status = @status
      );

-- RelaxCollectionOnPaidInvoice is the risk-graded RELAX driver (PR #9, design
-- §7-A "relax back toward arrears only on sustained clean standing"). It is the
-- inverse of the charge cycle's tighten: when an invoice is PAID, an account that
-- was tightened to 'prepaid' is conservatively re-trusted back to 'arrears' — but
-- ONLY when no delinquency remains. The guards make it safe + idempotent:
--   - resolve the account from the paid invoice's mirror row (subquery on
--     stripe_invoice_id);
--   - act only on a 'prepaid' account (a 'arrears' account is already relaxed →
--     no-op);
--   - relax only when the account has NO other 'open'/'uncollectible' invoice
--     (the same delinquency predicate AccountHasUnpaidInvoice uses) — a single
--     paid invoice while another is still unpaid must NOT re-trust.
-- It NEVER charges (the charge cycle is tighten-only); relax + charge are
-- decoupled so an account is never relaxed and charged in the same beat. The
-- caller invokes this AFTER ApplyInvoiceStatus has landed the 'paid' status, so
-- the just-paid invoice is no longer counted as unpaid by the NOT EXISTS guard.
-- :execrows → 1 = relaxed, 0 = no-op (not prepaid, or still delinquent, or no
-- mirror row); the Go layer logs the outcome but treats 0 as success.
-- name: RelaxCollectionOnPaidInvoice :execrows
UPDATE ms_billing.accounts AS a
SET usage_billing_mode = 'arrears'
WHERE a.id = (
        SELECT inv.account_id FROM ms_billing.invoices AS inv
        WHERE inv.stripe_invoice_id = $1
      )
  AND a.usage_billing_mode = 'prepaid'
  -- Invoice reconciliation remains legal after organization retirement, but
  -- paid webhooks must never reactivate the retired account's collection rail.
  AND ms_billing.account_org_billing_active_after_shared_lock(a.id)
  AND NOT EXISTS (
        SELECT 1 FROM ms_billing.invoices i
        WHERE i.account_id = a.id
          AND i.status IN ('open', 'uncollectible')
      );

-- MarkInvoiceFailed sets the sticky ever_failed flag (migration 039) on an
-- invoice that failed a payment (invoice.payment_failed / marked_uncollectible).
-- ever_failed is what lets ServiceBlockSignals count an invoice that is still
-- 'open' after a failed charge (a currently-'uncollectible' invoice the
-- derivation already catches by status). :execrows, but the caller ignores the
-- count: the flag is a set-only latch (a second failure event for the same
-- invoice re-sets it to the same value — 0 rows, a harmless no-op), and the
-- failed-charge STREAK is derived at read time from these facts + created_at,
-- not maintained as a counter, so there is nothing to double-count. Keyed on the
-- invoice, so it is a safe no-op when the mirror row has not landed yet.
-- name: MarkInvoiceFailed :execrows
UPDATE ms_billing.invoices
SET ever_failed = true
WHERE stripe_invoice_id = $1
  AND NOT ever_failed;

-- FlagPaymentMethodFraud latches fraud_blocked (migration 038) on the disputed /
-- early-fraud-warned physical card so the service-block gate (ServiceBlockSignals)
-- stops counting it as usable. The charge.dispute.created / radar.early_fraud_
-- warning.created events carry only a charge id, so the handler first retrieves
-- the charge from Stripe to get the customer id + card fingerprint + pm id, then
-- calls this.
--
-- CARD-SCOPED, account-bounded. It flags, within the charge's account, every
-- ACTIVE mirror row that is the disputed physical card, matched by EITHER key
-- (additive OR):
--   - FINGERPRINT — the canonical "same physical card" identity, robust to the
--     duplicate-collapse re-keying in ResolvePendingAddCardRequest (which mints
--     a fresh pm_* per re-add); no LIMIT, so all same-card siblings are covered.
--   - exact PM ID — catches a mirror row whose fingerprint is NULL (legacy
--     pre-005 rows, or wallet-tokenized cards) but whose stripe_payment_method_id
--     is exactly the charge's pm — which the fingerprint arm would miss.
-- Both arms are guarded against an empty key (a non-card charge with neither is
-- short-circuited to drift in the handler), so an empty param never widens the
-- match. Each arm still matches only the ONE physical card (pm id is unique;
-- fingerprint is that card's identity), so no OTHER card is touched, and the
-- stripe_customer_id bound means a shared card on a DIFFERENT account is
-- untouched. Set-only + NOT fraud_blocked makes it idempotent — a replay, or the
-- second of the dispute/EFW pair for the same card, flags 0 rows. deleted_at IS
-- NULL keeps it to gate-visible cards. :execrows → 0 = drift/no-op (never
-- mirrored, already detached, or already flagged): the Go layer logs
-- drift_warning and ACKs 200.
-- name: FlagPaymentMethodFraud :execrows
UPDATE ms_billing.payment_methods_mirror pmm
SET fraud_blocked    = true,
    fraud_reason     = @fraud_reason,
    fraud_flagged_at = now()
FROM ms_billing.accounts a
WHERE pmm.account_id = a.id
  AND a.stripe_customer_id = @stripe_customer_id
  AND pmm.deleted_at IS NULL
  AND NOT pmm.fraud_blocked
  AND (
        (NULLIF(@fingerprint::text, '') IS NOT NULL AND pmm.fingerprint = @fingerprint)
     OR (NULLIF(@stripe_payment_method_id::text, '') IS NOT NULL AND pmm.stripe_payment_method_id = @stripe_payment_method_id)
      );

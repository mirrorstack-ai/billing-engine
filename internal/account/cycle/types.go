// Package cycle implements the Milestone D period-rollup + developer-settlement
// surface for billing-engine: turning raw usage_events into the immutable,
// priced billable record (usage_aggregates) and accruing the developer
// revenue-share ledger (developer_settlements).
//
//	RollupPeriod      aggregate usage_events per (app, module, metric) by kind,
//	                  price per the pricing plane, snapshot onto usage_aggregates
//	SettleDevelopers  per module: platform_take + developer_owed from the
//	                  period's charged income, accrued into developer_settlements
//
// This is PR #5 of Milestone D: the RollupPeriod / SettleDevelopers Service
// methods + tests. The scheduled trigger (cmd/billing-cycle) and the Stripe
// charge rail are PR #6 — RollupPeriod is a plain Service method here, NOT a
// dispatcher action.
//
// PRICING PLANE (design §4 Axis 3, LOCKED):
//   - custom (third-party) metric → charged = quantity × unit_price_micros,
//     multiplier 10/10 (NO markup). The platform's cut on third-party usage is
//     the dev-side margin-share at settlement, not a customer markup.
//   - platform-infra / built-in metric (reserved infra.* / platform.* names) →
//     cost × 12/10. NOTE: infra.* metrics are not ingested until PR #10, so in
//     practice every metric now is custom (10/10) — but the plane logic is
//     implemented and defaults safely.
//
// SETTLEMENT (design §4 Axis 3 / §8): per module developer_owed =
// margin_share × (income − infra), where margin_share = 15% published /
// 30% private (default private 30% when unknown), income = Σ charged for the
// module's metrics, infra = COGS = 0 for now (lands with PR #10). developer_id
// is NOT known to billing-engine yet (no module→developer sync) so the row is
// keyed on module_id with developer_id NULL; status='accrued' (payout deferred
// to B2B2B).
//
// Money is integer micro-dollars end to end, round-half-up deterministically
// (matching the #16 precedent); NEVER float for money.
package cycle

import (
	"github.com/google/uuid"
	"time"

	"github.com/mirrorstack-ai/billing-engine/internal/account/usage"
)

// Kind aliases usage.Kind so the cycle package speaks the same accumulation
// vocabulary as the ingest path without re-declaring the four constants.
type Kind = usage.Kind

// AggregationKey aliases the catalog-owned usage aggregation identity.
type AggregationKey = usage.AggregationKey

// Visibility aliases usage.Visibility (the developer margin-share class).
type Visibility = usage.Visibility

// Customer markup multipliers (design §4 Axis 3). Custom metrics carry the
// identity 10/10 (no markup); platform-infra / built-in metrics carry 12/10
// (= 1.2×). The numerator/denominator are snapshotted onto each aggregate so a
// later rate change for a different metric class never rewrites a closed
// invoice.
const (
	customMarkupNum = 10 // custom metric: charge = raw_cost × 10/10 (= 1×)
	customMarkupDen = 10

	// platform-infra / built-in: charge = cost × 12/10 (= 1.2×). The fraction is
	// defined once, in usage, so the bill's customer unit prices share it.
	infraMarkupNum = usage.InfraMarkupNum
	infraMarkupDen = usage.InfraMarkupDen
)

// Developer margin-share rates (design §4 Axis 3 / §8), as integer fractions
// of (income − infra). published = 15%, private = 30%. Default private (the
// higher take) when a module's visibility is unknown, so the platform never
// under-collects on a lagging publish (design §7-B).
const (
	publishedTakeNum = 15 // published module: platform takes 15%
	publishedTakeDen = 100

	privateTakeNum = 30 // private module (and unknown default): platform takes 30%
	privateTakeDen = 100
)

// MetricAggregate is one rolled-up, priced billable line — the in-memory form
// of a usage_aggregates row before it is upserted. All money is int64 micros.
type MetricAggregate struct {
	AppID    uuid.UUID
	ModuleID uuid.UUID
	Metric   string
	// Model is the AI pricing dimension (migration 018): '' for non-AI metrics,
	// a roster model id for infra.ai.*. Part of the usage_aggregates idempotency
	// key so two models on one metric are distinct billable rows.
	Model string
	// ModuleVersion is the version-attribution dimension (migration 023): ''
	// for a version-less event, the emitting module's version otherwise.
	// Purely reporting — it never affects price — but it is part of the
	// usage_aggregates idempotency key so two versions on one metric are
	// distinct billable rows, exactly like two models are distinct under 018.
	ModuleVersion  string
	Kind           Kind
	AggregationKey AggregationKey
	// DevServed marks a line the developer's dev tunnel produced (migration
	// 073). It is part of the usage_aggregates idempotency key — a module
	// tunnelled mid-period has BOTH kinds of usage of one metric in one
	// period, and without this in the key one upsert silently overwrites the
	// other. ChargedMicros below IS computed and stored for such a row (the
	// console shows the developer what the test would have cost); it is
	// excluded from every money sum instead of being zeroed here, so the
	// display figure and the collectable figure never have to be reconciled.
	DevServed bool

	// BillableQuantity is the per-kind aggregate (count/sum → SUM, peak → MAX,
	// time_weighted → integral). Carried as the exact NUMERIC string so the
	// store re-encodes it without a float round-trip.
	BillableQuantity string

	UnitPriceMicros int64
	MarkupNum       int
	MarkupDen       int
	RawCostMicros   int64
	ChargedMicros   int64
	// SetAside marks a line whose amount could not be billed (migration 099):
	// RawCostMicros and ChargedMicros are 0, BillableQuantity and
	// UnitPriceMicros stay as measured. See RollupSummary.SetAsideLines.
	SetAside bool

	// ActiveSeconds / PeriodDays (migration 044) are the window-proration
	// reproducibility snapshot for a LEVEL metric (peak, time_weighted): the
	// version's active window (window_v, seconds) and the whole rollup
	// period length (P, days) at rollup time, so a closed invoice can
	// re-derive the exact per-version window fraction without re-reading
	// usage_events. nil for the additive kinds (count/sum — proration never
	// applies to them) and for a LEVEL row with no window data (a unit-test
	// fake bypassing the real rollup SQL). Pointers (not "" sentinels, unlike
	// Model/ModuleVersion) because NULL and "genuinely zero" are distinct
	// here — a zero-length window is real data, absence is not.
	ActiveSeconds *string
	PeriodDays    *string
}

// RollupSummary reports what a RollupPeriod call wrote: the period it targeted
// and the per-metric aggregates it upserted (idempotent — a re-run upserts the
// identical set).
//
// 🔴 TotalChargedMicros IS THE COLLECTABLE TOTAL, NOT Σ Aggregates[].Charged.
// Every aggregate is priced, dev_served ones included, but a dev_served line is
// never collected (migration 073), so it accrues to DevServedChargedMicros
// instead. A caller wanting "what the period actually costs the customer" wants
// TotalChargedMicros; a caller wanting "what the developer's tunnel testing
// would have cost" wants DevServedChargedMicros; nothing wants their sum.
type RollupSummary struct {
	PeriodID   uuid.UUID
	Aggregates []MetricAggregate
	// TotalChargedMicros is Σ charged_micros over the NON-dev_served
	// aggregates — the customer-billable total for the period.
	TotalChargedMicros int64
	// DevServedChargedMicros is Σ charged_micros over the dev_served
	// aggregates — priced and displayed, collected never. It is reported
	// separately so a rollup can never accidentally add it to the bill by
	// summing one field.
	DevServedChargedMicros int64
	// UnpricedCustomMetrics lists, once per distinct (module, metric,
	// module_version), every CUSTOM metric this rollup priced at 0 because no
	// price resolved anywhere: no version snapshot, no per-model row, no catalog
	// price (billing-engine#121). The line is still written and still charges 0
	// (one developer's missing price must not fail the whole cycle), but it is
	// never silent: RollupPeriod logs a warning per entry and cmd/billing-cycle
	// totals the count into its run summary. A deliberate ms.Price(0) resolves
	// priced=true and is NOT listed here. A reserved metric never appears: an
	// unpriced reserved metric fails the rollup instead.
	UnpricedCustomMetrics []UnpricedMetric
	// SetAsideLines counts the lines this rollup stored at 0 with the set_aside
	// mark because their amount is outside [0, maxLineMicros]. Each one is also
	// logged where it was set aside; every other line is billed as usual.
	SetAsideLines int
}

// UnpricedMetric names one custom metric a rollup priced at 0 for want of any
// price — see RollupSummary.UnpricedCustomMetrics.
type UnpricedMetric struct {
	ModuleID      uuid.UUID
	Metric        string
	ModuleVersion string
}

// ModuleSettlement is one accrued developer-settlement line — the in-memory
// form of a developer_settlements row. DeveloperID is the zero UUID (NULL in
// the DB) until a module→developer sync exists.
type ModuleSettlement struct {
	ModuleID            uuid.UUID
	IncomeMicros        int64
	InfraMicros         int64
	MarginShareClass    Visibility
	PlatformTakeMicros  int64
	DeveloperOwedMicros int64
}

// SettlementSummary reports what a SettleDevelopers call accrued.
type SettlementSummary struct {
	PeriodID    uuid.UUID
	Settlements []ModuleSettlement
}

// BillingRunStatus is the terminal state of a RunBillingCycle attempt. It
// mirrors the ms_billing.billing_runs.status CHECK one-for-one.
type BillingRunStatus string

const (
	// RunStatusInvoiced is the terminal success state: either the arrears
	// charge was created + the invoice mirrored, OR the netted arrears were 0
	// (nothing to charge — the run is "done" with no Stripe call).
	RunStatusInvoiced BillingRunStatus = "invoiced"

	// RunStatusSkippedNoPM means the account had positive arrears but no usable
	// default payment method. The usage is RETAINED (the usage_aggregates rows
	// are untouched); the next cycle re-attempts. NOT a failure, NOT lost usage.
	RunStatusSkippedNoPM BillingRunStatus = "skipped_no_pm"

	// RunStatusFailed means the charge errored after the PM gate (Stripe call or
	// mirror failed). Terminal; PR #7 webhook reconciliation + risk-graded
	// retry build on this. The run row stays so the failure is auditable.
	RunStatusFailed BillingRunStatus = "failed"

	// RunStatusSkippedPrepaid means the risk-graded gate (PR #9) did NOT
	// off-session-charge this cycle's accrued arrears because the account is in
	// 'prepaid' usage_billing_mode — either it was already prepaid, or the
	// risk-judge just tightened it to prepaid this cycle (delinquency / over
	// credit_limit / usage spike). The usage is RETAINED (usage_aggregates
	// untouched); it is NOT lost. The prepaid-credit WALLET (balance / top-ups)
	// that would settle it is a DEFERRED follow-up. NOT a failure, NOT lost usage.
	//
	// This status is reserved for a MODE-driven skip. A per-cycle spend_ceiling
	// breach (which does NOT change the mode) is RunStatusSkippedCeiling — the two
	// are kept distinct so an operator querying billing_runs can tell "account is
	// in prepaid mode" apart from "arrears exceeded the customer-set spend ceiling
	// for this one cycle".
	RunStatusSkippedPrepaid BillingRunStatus = "skipped_prepaid"

	// RunStatusSkippedCeiling means the netted arrears would breach the account's
	// customer-set spend_ceiling (the hard per-cycle bill-shock cap) so the
	// off-session charge was skipped this cycle — WITHOUT changing the account's
	// usage_billing_mode (the ceiling is a per-cycle cap, not a mode/trust
	// transition; the next cycle re-attempts once the ceiling is raised or the
	// arrears netted below it). The usage is RETAINED. Distinct from
	// RunStatusSkippedPrepaid so the skip reason is unambiguous in the audit trail.
	RunStatusSkippedCeiling BillingRunStatus = "skipped_ceiling"

	// RunStatusProposed: the intent cutover was armed, so this run's charge
	// was SEALED AS INTENTS and nothing was collected.
	//
	// Terminal for this worker and distinct from every other outcome on
	// purpose. It is not 'invoiced' — no invoice exists and no money moved —
	// and it is not 'failed'. Recording it as either would corrupt the
	// measurement the legacy drop depends on:
	// scripts/legacy-drop-preconditions.sql asks whether any boundary run is
	// still in flight, and a proposed run reading as 'pending' would block the
	// drop forever while one reading as 'invoiced' would claim money was
	// collected that never was.
	RunStatusProposed BillingRunStatus = "proposed"
)

// chargeCurrency is the Stripe charge currency. Fixed to usd for v1 (matching
// the card-on-file Checkout Session currency); multi-currency is a future
// concern that travels with per-account billing locale.
const chargeCurrency = "usd"

// ChargeSummary reports what a RunBillingCycle call did for one (account,
// period). It is the in-memory account of the run row + (when a charge
// happened) the mirrored invoice.
//
// FirstRun is false when InsertBillingRun hit the idempotency gate — the window
// already has an 'invoiced' (terminal-success) run — so the cycle did NOTHING
// this call (no arrears read, no Stripe charge). Callers MUST treat
// FirstRun=false as success, not an error: the work was already done. A
// non-terminal prior run (skipped_no_pm / failed / pending-died-mid-flight) is
// RECLAIMED and re-attempted, so it reports FirstRun=true.
type ChargeSummary struct {
	// FirstRun is true when this call performed a charge attempt — either it
	// inserted a fresh billing_runs row, or it reclaimed a non-terminal one
	// (skipped_no_pm / failed / pending). False = idempotent no-op: the window
	// already has an 'invoiced' run.
	FirstRun bool

	// Status is the terminal run status this call set. Zero ("") when
	// FirstRun is false (no status was set this call).
	Status BillingRunStatus

	// ArrearsMicros is the netted USAGE arrears = max(0, Σ charged_micros −
	// allowanceMicros) the cycle computed for the CLOSED period.
	ArrearsMicros int64

	// AdvanceBaseMicros is the NEW period's advance base fee: Σ over the
	// account's live apps of each app's plan base. 0 for a pre-backfill
	// account (no mirror rows). Module overage is billed SEPARATELY as
	// AdvanceOverageMicros, not folded into an app's base.
	AdvanceBaseMicros int64

	// AdvanceOverageMicros is the NEW period's advance overage precharge
	// (scenario 6, Leg 2): ModuleOverageFeeMicros × the count of ongoing
	// over-modules (live install timers that are "over" per the live FIFO and
	// already charged at least once). Billed FULL (not prorated — the module
	// exists for the whole new period) on the same boundary invoice. 0 when no
	// ongoing over-module continues into the new period.
	AdvanceOverageMicros int64

	// AdvanceDomainsMicros is the NEW period's full custom-domain fee:
	// DomainFeeMicros times the number of live domains activated before the
	// period opened. The activation-period proration is charged separately by
	// SweepDomainCharges.
	AdvanceDomainsMicros int64

	// MembersMicros is the CLOSED period's extra-member fee (migration 077,
	// owner 2026-09-13), billed in arrears on this boundary: Σ over every app
	// that held members in the period of max(0, high-water count − included
	// count of the plan in force during the period) × usage.ExtraMemberFeeMicros.
	MembersMicros int64

	// WalletDrawnMicros is the portion of this boundary settled by the universal
	// credit wallet before any collection/risk/payment-method gate. Credits-mode
	// accounts debit the full boundary total (the wallet may go negative under
	// their configured credit policy); standard accounts debit only positive,
	// spendable credit lots and send the remainder through Stripe.
	WalletDrawnMicros int64

	// ChargedCents is the whole-cent amount sent to Stripe (micros → cents
	// round-half-up over arrears + advance base + advance overage + domains). 0
	// when no charge happened.
	ChargedCents int64

	// StripeInvoiceID is the created Stripe invoice id, empty when no charge
	// happened (zero arrears or skipped_no_pm).
	StripeInvoiceID string
	// ProposedDigests are the intents this run's charge was sealed as, when
	// the intent cutover was armed. Empty on the legacy path.
	//
	// The link from a legacy run to the intents that replaced its charge is
	// what makes the cutover auditable in both directions — from the row to
	// the documents, and from a document back to the row that caused it.
	ProposedDigests []string
}

// CreditBillingMode is the universal-wallet billing mode stored in
// ms_billing.accounts.billing_mode. It is intentionally separate from
// BillingMode, which models the older arrears/prepaid collection-risk state.
type CreditBillingMode string

const (
	CreditBillingModeStandard CreditBillingMode = "standard"
	CreditBillingModeCredits  CreditBillingMode = "credits"
)

// WalletDrawdown reports the durable debit selected for one account-period.
// DrawnMicros is always non-negative even though the ledger rows are negative.
//
// BoundaryChargeFrozen is set only by DrawBillingRunWalletCredits. In that
// path the same transaction that commits the ledger debit also freezes the
// exact Stripe remainder on the owning billing_run. A reclaim can therefore
// finish from billing_runs alone even when the wallet master switch is now
// truly off and migration-048 SQL is forbidden.
type WalletDrawdown struct {
	Mode                 CreditBillingMode
	DrawnMicros          int64
	BoundaryCharge       FrozenBoundaryCharge
	BoundaryChargeFrozen bool
}

// WalletCreditState is the read-only eligibility probe for the boundary draw.
// SpendableBalanceMicros excludes expired/exhausted lots and is never negative;
// PeriodDrawnMicros is the already-recorded positive magnitude for this window.
type WalletCreditState struct {
	Mode                   CreditBillingMode
	SpendableBalanceMicros int64
	PeriodDrawnMicros      int64
}

// executionWindow is how long a proposed charge stays collectable.
//
// It is a property of the EXECUTION, not of what is being billed for. The
// window docs/DESIGN.md §4 checks answers "is it still reasonable to take
// this money", and the answer stops being yes some time after the charge was
// derived — not at the end of the period the charge covers.
//
// Two shipped legs sealed the coverage window here instead, which made every
// intent they produced dead on arrival: the leg runs at or after the period
// boundary, so the window had already closed when the document was sealed.
//
// Thirty days is chosen to be longer than any retry or backlog this engine
// has, and short enough that a charge nobody collected stops being collectable
// rather than surfacing months later on a customer's card.
const executionWindow = 30 * 24 * time.Hour

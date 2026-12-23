package cycle

import (
	"context"
	"errors"
	"fmt"
	"github.com/mirrorstack-ai/billing-engine/internal/intent"
	"github.com/mirrorstack-ai/billing-engine/internal/intent/proposer"
	"log/slog"
	"math/big"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/mirrorstack-ai/billing-engine/internal/account/billing"
	"github.com/mirrorstack-ai/billing-engine/internal/account/credit/rollout"
	"github.com/mirrorstack-ai/billing-engine/internal/account/platformfunded"
	"github.com/mirrorstack-ai/billing-engine/internal/account/usage"
	"github.com/mirrorstack-ai/billing-engine/internal/billingperiod"
	billingstripe "github.com/mirrorstack-ai/billing-engine/internal/shared/stripe"
)

// Service implements the period rollup + developer settlement + the Stripe
// charge cycle + the app base-fee surface (RegisterApp / SyncAppModules). It
// composes a Store and (for the charge legs) a Stripe Client. nowFn is
// injectable for deterministic tests (RegisterApp windows "now" into the
// account's current anchored period).
type Service struct {
	store        Store
	stripe       billingstripe.Client
	platformOrgs platformfunded.Set // PORG; the zero set is empty
	// proposer, when set, cuts a charge leg over to the intent path:
	// the leg derives the same amount it always did, seals it, stores
	// it, and STOPS. Something holding the write port decides whether
	// to collect it.
	//
	// nil is the legacy path, so a deployment that installs nothing
	// behaves exactly as before. That is what makes the cutover
	// reversible per leg rather than all at once, and what lets it wait
	// on shadow reconciliation (docs/DESIGN.md §11 step 4) instead of
	// being blocked by it.
	proposer      chargeProposer
	demerit       DemeritCloser
	allowance     UsageAllowanceReader
	nowFn         func() time.Time
	walletEnabled bool
	// creditRollout is the immutable, account-scoped production rollout
	// controller. nil deliberately preserves the component-test behavior of
	// WithCreditWallet(true); production roots install a controller so an
	// off/excluded account returns before any migration-048 wallet read.
	creditRollout *rollout.Controller
	// bill is the ONE audited account-bill pricing spine (usage.Service),
	// injected via WithAccountBill. ListSponsoredOrgs reuses it to price each
	// sponsored org's current-window total instead of growing a second rollup.
	// nil until wired — only ListSponsoredOrgs depends on it (the charge/rollup
	// legs never touch it), so rollup-only wiring leaves it nil.
	bill AccountBillReader
	// estimate is the disposable accrued-estimate and standing reconciler.
	// Boundary pricing is authoritative, so RunBillingCycle seeds the new
	// period and pushes its post-draw verdict best-effort.
	estimate BoundaryEstimateReconciler
	// walletObserver refreshes standing after a first-time mid-period wallet
	// debit (creation proration or module overage). Those draws can commit an
	// unsecured residual, so waiting for the next boundary would leave a
	// credits-only account serving against a negative posted balance.
	walletObserver WalletMutationObserver
}

// AccountBillReader is the account-bill read ListSponsoredOrgs reuses to price
// a sponsored org's current-window total — satisfied by *usage.Service. Narrow
// on purpose: only GetAccountBill's TotalMicros feeds the sponsored roster.
type AccountBillReader interface {
	GetAccountBill(ctx context.Context, req usage.GetAccountBillRequest) (*usage.GetAccountBillResponse, error)
}

// UsageAllowanceReader answers the plans' 用量減免 for an account and period
// (PR-4): the figure the boundary charge nets off the closed period's arrears,
// computed by the bill's own per-app function so the customer's bill and the
// charge can never disagree. usage.Service implements it.
type UsageAllowanceReader interface {
	AccountUsageAllowanceMicros(ctx context.Context, accountID uuid.UUID, periodStart, periodEnd time.Time) (int64, error)
}

// WithUsageAllowance wires the allowance read; unwired (rollup-only wiring,
// tests) nets nothing, which is the pre-PR-4 posture.
func (s *Service) WithUsageAllowance(r UsageAllowanceReader) *Service {
	s.allowance = r
	return s
}

// UsageAllowanceMicros is the account's 用量減免 for the closed period, 0
// when unwired. An error is returned, never swallowed: charging without the
// allowance would overcharge, so the caller fails the run and retries.
func (s *Service) UsageAllowanceMicros(ctx context.Context, accountID uuid.UUID, periodStart, periodEnd time.Time) (int64, error) {
	if s.allowance == nil {
		return 0, nil
	}
	return s.allowance.AccountUsageAllowanceMicros(ctx, accountID, periodStart, periodEnd)
}

// BoundaryEstimateReconciler is the narrow post-draw seam used at an
// authoritative cycle boundary. periodStart is the period that just opened;
// amountMicros is zero because both closed-period arrears and the new period's
// recurring advance fees were settled by the durable draw.
type BoundaryEstimateReconciler interface {
	ReconcileBoundary(ctx context.Context, accountID uuid.UUID, periodStart time.Time, amountMicros int64) error
}

// WalletMutationObserver is the narrow post-commit seam for first-time
// mid-period credit-wallet draws.
type WalletMutationObserver interface {
	ObserveAccount(ctx context.Context, accountID uuid.UUID) error
}

// NewService wires a Service. store is required; passing nil panics at the
// first call site. stripe is required only for the charge legs (RunBillingCycle
// and RegisterApp's creation-proration invoice); RollupPeriod / SettleDevelopers
// never touch Stripe, so a nil stripe is tolerated for rollup-only wiring (it
// panics only if a charge leg is then called). Mirrors the billing.Service
// constructor pattern.
func NewService(store Store, stripe billingstripe.Client) *Service {
	return &Service{store: store, stripe: stripe, nowFn: time.Now}
}

// periodClosedByActivation is the D1d no-retroactive-catch-up decision shared
// by the creation-proration leg and the module-overage leg: given the anchored
// period CONTAINING anchorInstant (an app's created_at, or a module timer's
// installed_at) resolved against the account's activation anchor, report
// whether the account only activated AT OR AFTER that period's end — i.e. was
// never chargeable for the period's ENTIRE duration, so charging now (however
// late the sweep runs) would be retroactive catch-up. Compared against
// activatedAt, NOT "now": ordinary sweep/grace delay pushing a charge a few
// days past periodEnd for an already-activated account is expected, not
// retroactive, and must still charge normally — only the caller decides what
// to persist when closed=true (each leg's own permanent-skip marker).
func periodClosedByActivation(anchorInstant, activatedAt time.Time) (periodStart, periodEnd time.Time, closed bool) {
	anchorDay := billingperiod.AnchorDay(activatedAt)
	periodStart, periodEnd = billingperiod.AnchoredPeriodWindow(anchorInstant.UTC(), anchorDay)
	return periodStart, periodEnd, !activatedAt.Before(periodEnd)
}

// offSessionChargePermitted is the collection-mode gate shared by the
// creation-proration and per-module-overage legs (review 2026-07-06, H10): an
// account in PREPAID mode is never auto-charged off-session — by ANY leg, not
// only the boundary spine (which gates itself inside RunBillingCycle). The
// skip must be TRANSIENT (retried, nothing resolved/armed): the webhook-driven
// relax can flip the account back to arrears, at which point the deferred
// charges fire through their unchanged deterministic idem keys.
func (s *Service) offSessionChargePermitted(ctx context.Context, accountID uuid.UUID) (bool, error) {
	acct, err := s.store.AccountCollection(ctx, accountID)
	if err != nil {
		return false, billing.Internal("account collection lookup failed", err)
	}
	return acct.Mode != BillingModePrepaid, nil
}

// resolveChargeableCustomer is the PM-gate + Stripe-customer resolution shared
// by all three charge legs (RunBillingCycle, ChargeCreationProration,
// ChargeModuleOverage): no usable default PM -> ok=false (the caller's own
// skip status, transient/retried); a usable PM implies a Stripe Customer (a
// card can't attach without one) -> an empty custID here is an anomaly,
// surfaced as an error rather than silently auto-creating a Customer.
//
// The FUNDING HOP (org-billing D1): an org account whose designation names a
// sponsor gates on — and charges — the SPONSOR's default PM + Stripe
// customer; every other account funds itself. Resolved here, at charge time,
// so a designation switch re-routes only future charges; everything else
// (run rows, invoice mirror, ms_charge_ref) stays keyed to accountID, and a
// sponsor revoke degrades to the ordinary transient no_pm skip.
func (s *Service) resolveChargeableCustomer(ctx context.Context, accountID uuid.UUID) (custID string, ok bool, err error) {
	fundingID, err := s.store.ChargeFundingAccount(ctx, accountID)
	if err != nil {
		return "", false, billing.Internal("funding account lookup failed", err)
	}
	hasPM, err := s.store.HasUsableDefaultPM(ctx, fundingID)
	if err != nil {
		return "", false, billing.Internal("usable PM check failed", err)
	}
	if !hasPM {
		return "", false, nil
	}
	custID, err = s.store.AccountStripeCustomer(ctx, fundingID)
	if err != nil {
		return "", false, billing.Internal("stripe customer lookup failed", err)
	}
	if custID == "" {
		return "", false, billing.Internal("account has a usable PM but no Stripe customer id", nil)
	}
	return custID, true, nil
}

// recoveryCustomer resolves the Stripe customer a CRASHED charge attempt's
// invoice is searched under (FindInvoiceByRef) — through the SAME funding hop
// the fresh-charge path applied when it created the invoice, so recovery and
// charge always look at the same customer. For a sponsor-funded org account
// the attribution account usually has NO Stripe customer at all; searching it
// would turn every recovery into a loud error, or a false "nothing" that
// re-charges fresh. Deliberately NOT PM-gated, matching each recovery leg's
// reconcile-before-gates posture.
//
// Known narrow gap: a funding SWITCH between the crashed attempt and this
// recovery resolves the NEW instrument, so the old instrument's invoice is
// invisible here — the deterministic idempotency keys (~24h) then return the
// ORIGINAL invoice on the re-charge attempt, the same backstop the Search-lag
// note in RunBillingCycle already relies on. The recorded-instrument
// hardening (stamping the funding account onto the attempt markers) travels
// with the org-billing W2 transfer wave.
func (s *Service) recoveryCustomer(ctx context.Context, accountID uuid.UUID) (string, error) {
	fundingID, err := s.store.ChargeFundingAccount(ctx, accountID)
	if err != nil {
		return "", err
	}
	return s.store.AccountStripeCustomer(ctx, fundingID)
}

// WithNow overrides the Service clock — deterministic-test hook only (mirrors
// the usage.Service nowFn seam). Returns the Service for chaining.
// DemeritCloser is the exposure pool's cycle-close transition (budget.Store,
// migration 085): once per account per close, +p when a late invoice has
// stayed unpaid a full cycle, −r when the cycle was clean.
type DemeritCloser interface {
	ApplyDemeritAtClose(ctx context.Context, accountID uuid.UUID, closeAt time.Time) (demerit float64, applied bool, err error)
}

// WithDemeritCloser wires the delinquency score's close transition; nil
// (rollup-only wiring, tests) skips it.
func (s *Service) WithDemeritCloser(c DemeritCloser) *Service {
	s.demerit = c
	return s
}

// CloseDemerit applies the account's cycle-close demerit transition for the
// boundary at closeAt. Idempotent per close; a no-op without a closer.
func (s *Service) CloseDemerit(ctx context.Context, accountID uuid.UUID, closeAt time.Time) (float64, bool, error) {
	if s.demerit == nil {
		return 0, false, nil
	}
	return s.demerit.ApplyDemeritAtClose(ctx, accountID, closeAt)
}

func (s *Service) WithNow(now func() time.Time) *Service {
	s.nowFn = now
	return s
}

// WithPlatformOrgs installs PORG (internal/account/platformfunded). The default
// empty set changes nothing; RegisterApp and QuoteChange consult it FIRST for an
// org owner, whatever account rows exist for that org.
func (s *Service) WithPlatformOrgs(set platformfunded.Set) *Service {
	s.platformOrgs = set
	return s
}

// WithCreditWallet enables access to the migration-048 credit-wallet schema.
// It defaults to false so callers must opt in only after the startup capability
// probe succeeds. Returns the Service for chaining.
// chargeProposer is the narrow seam a cut-over leg proposes through.
//
// An interface rather than the concrete *proposer.Proposer so that this
// package does not depend on the intent packages at all when no
// proposer is installed — and so a test can observe a proposal without
// a database.
type chargeProposer interface {
	Propose(ctx context.Context, c proposer.Charge) (intent.ChargeIntent, error)
	// ProposeGroup seals several charges that must settle on ONE invoice.
	//
	// The period boundary needs it and the other legs do not: a boundary is
	// two charge kinds — the closed period's usage arrears and the next
	// period's subscription — and an intent carries one kind, because the
	// kind selects which rule of a standing authorization applies. Proposing
	// them separately would let the executor collect them as two invoices
	// with two roundings, which is not what the legacy path takes.
	ProposeGroup(ctx context.Context, charges []proposer.Charge) ([]intent.ChargeIntent, error)
	// Digest is the digest Propose(c) would store, derived WITHOUT storing;
	// IntentState is what became of a stored digest (found=false: nothing
	// stored). Together they let a leg that lost its own record of a seal
	// ask before it seals again (the plan-change card leg, settlePlanChange).
	Digest(ctx context.Context, c proposer.Charge) (string, error)
	IntentState(ctx context.Context, digest string) (state string, found bool, err error)
}

// WithIntentProposer cuts this service's charge legs over to the intent
// path.
//
// docs/VERIFICATION.md §5 wants the write port only in the isolated
// executor deployment. A leg that proposes holds no write port, so once
// every leg is cut over, cmd/billing-cycle stops being able to charge
// anyone — which is a stronger statement than any check over its call
// graph could make.
func (s *Service) WithIntentProposer(p chargeProposer) *Service {
	s.proposer = p
	return s
}

// IntentProposerArmed reports whether the intent cutover seam is
// attached to this service.
//
// It exists so a deployment test can prove the wiring, rather than a
// comment asserting it. WithIntentProposer spent its first two legs
// with no non-test caller: every cutover branch was unreachable in
// production and nothing failed, because nothing could observe the
// difference from outside the package.
func (s *Service) IntentProposerArmed() bool { return s.proposer != nil }

func (s *Service) WithCreditWallet(enabled bool) *Service {
	s.walletEnabled = enabled
	return s
}

// WithCreditRollout installs the immutable account-scoped rollout controller
// used by the cycle money paths. The controller never enables the wallet by
// itself: WithCreditWallet(true) remains the startup schema-capability gate.
//
// Off/excluded accounts execute the exact legacy Stripe path without reading
// accounts.billing_mode or credit_ledger. Shadow-selected accounts may perform
// only the read-only classification probe and always preserve Stripe. Enforce
// first classifies through accounts.billing_mode alone; standard stays on the
// legacy path without a credit_ledger read, while credits may enter the wallet
// graph.
func (s *Service) WithCreditRollout(controller *rollout.Controller) *Service {
	s.creditRollout = controller
	return s
}

// creditWalletRailEnabled reports whether this worker must serialize fresh
// Stripe claims against durable mode transitions. Enforce applies to the whole
// component, not only the rollout cohort: cohort selection may limit standard
// account rollout, but it can never send an independently opted-in credits
// account back to Stripe. Shadow/off preserve the exact legacy path.
func (s *Service) creditWalletRailEnabled(accountID uuid.UUID) bool {
	if !s.walletEnabled {
		return false
	}
	if s.creditRollout == nil {
		return true
	}
	return s.creditRollout.Decide(accountID).Mode == rollout.ModeEnforce
}

// creditBillingModeReader is intentionally narrower than Store. Production's
// pgxStore implements it with a single accounts.billing_mode SELECT, while
// legacy component fakes need not implement it unless they exercise rollout.
type creditBillingModeReader interface {
	CreditBillingMode(context.Context, uuid.UUID) (CreditBillingMode, error)
}

// creditWalletChargeState selects a wallet charge rail before invoking any
// wallet graph. walletAllowed is the sole authorization consumed by the three
// cycle mutation legs; a returned state from shadow is diagnostic only.
func (s *Service) creditWalletChargeState(
	ctx context.Context,
	accountID uuid.UUID,
	periodStart, periodEnd time.Time,
) (state WalletCreditState, walletAllowed bool, err error) {
	state.Mode = CreditBillingModeStandard
	if !s.walletEnabled {
		return state, false, nil
	}

	// Preserve existing isolated component semantics. Production roots install
	// a controller; this fallback keeps the already-audited wallet component
	// tests useful without manufacturing rollout configuration in every case.
	if s.creditRollout == nil {
		state, err = s.store.WalletCreditState(ctx, accountID, periodStart, periodEnd)
		return state, err == nil, err
	}

	decision := s.creditRollout.Decide(accountID)
	if !decision.Selected {
		return state, false, nil
	}

	reader, ok := s.store.(creditBillingModeReader)
	if !ok {
		err = errors.New("cycle store does not implement the credit billing-mode probe")
		s.creditRollout.Observe(decision, 0, err)
		if decision.Shadowed() {
			slog.ErrorContext(ctx, "credit wallet shadow classification failed; preserving Stripe path",
				"error", err)
			return state, false, nil
		}
		return state, false, err
	}

	if decision.Shadowed() {
		var observed WalletCreditState
		result := s.creditRollout.CompareBoolean(
			ctx,
			accountID,
			false, // the legacy route does not enter the wallet money graph
			rollout.ReadOnlyBooleanEvaluatorFunc(func(ctx context.Context, accountID uuid.UUID) (bool, error) {
				mode, err := reader.CreditBillingMode(ctx, accountID)
				if err != nil {
					return false, err
				}
				if mode == CreditBillingModeStandard {
					// Classification is sufficient: a standard account has no
					// wallet money path to compare, so shadow must not read the
					// credit ledger.
					observed.Mode = CreditBillingModeStandard
					return false, nil
				}
				observed, err = s.store.WalletCreditState(ctx, accountID, periodStart, periodEnd)
				if err != nil {
					return false, err
				}
				if observed.Mode != mode {
					return false, fmt.Errorf(
						"credit billing mode changed during shadow classification: account=%s mode=%s state_mode=%s",
						accountID, mode, observed.Mode,
					)
				}
				return mode == CreditBillingModeCredits, nil
			}),
		)
		if result.Err != nil {
			// Shadow telemetry must never become a money-path outage or move the
			// account away from the exact legacy Stripe behavior.
			slog.ErrorContext(ctx, "credit wallet shadow classification failed; preserving Stripe path",
				"account_id", accountID, "error", result.Err)
			return state, false, nil
		}
		return observed, false, nil
	}

	started := time.Now()
	mode, err := reader.CreditBillingMode(ctx, accountID)
	if err != nil {
		s.creditRollout.Observe(decision, time.Since(started), err)
		return state, false, err
	}
	state.Mode = mode
	if mode == CreditBillingModeStandard {
		// This is the critical selected-standard no-touch boundary: no
		// WalletCreditState call, hence no credit_ledger access.
		s.creditRollout.Observe(decision, time.Since(started), nil)
		return state, false, nil
	}

	state, err = s.store.WalletCreditState(ctx, accountID, periodStart, periodEnd)
	if err == nil && state.Mode != mode {
		err = fmt.Errorf(
			"credit billing mode changed during enforce classification: account=%s mode=%s state_mode=%s",
			accountID, mode, state.Mode,
		)
	}
	s.creditRollout.Observe(decision, time.Since(started), err)
	if err != nil {
		return WalletCreditState{Mode: CreditBillingModeStandard}, false, err
	}
	return state, true, nil
}

// WithAccountBill injects the account-bill pricing spine ListSponsoredOrgs
// reuses to compute each sponsored org's current-window total (the *usage.Service
// wired in main). Optional dependency — mirrors WithBudgetEvaluator; only
// ListSponsoredOrgs needs it. Returns the Service for chaining.
func (s *Service) WithAccountBill(bill AccountBillReader) *Service {
	s.bill = bill
	return s
}

// WithBoundaryEstimateReconciler injects the disposable usage-estimate cache.
// It is optional: nil and failed writes both leave the charge path unaffected.
func (s *Service) WithBoundaryEstimateReconciler(estimate BoundaryEstimateReconciler) *Service {
	s.estimate = estimate
	return s
}

// WithWalletMutationObserver injects post-commit standing reconciliation for
// first-time mid-period credit-wallet draws. It is best-effort and optional.
func (s *Service) WithWalletMutationObserver(observer WalletMutationObserver) *Service {
	s.walletObserver = observer
	return s
}

func (s *Service) observeWalletMutation(ctx context.Context, accountID uuid.UUID) {
	if s.walletObserver == nil {
		return
	}
	if err := s.walletObserver.ObserveAccount(ctx, accountID); err != nil {
		// The wallet debit is already committed. Never convert notification or
		// disposable-cache failure into a money-path retry.
		slog.ErrorContext(ctx, "wallet mutation committed; standing observation failed",
			"account_id", accountID, "error", err)
	}
}

// RollupPeriod turns the account's raw usage_events for [periodStart,
// periodEnd) into the immutable, priced billable record (usage_aggregates).
// It:
//  1. opens (idempotently) the billing_periods row for the window,
//  2. aggregates events per (app, module, metric) by kind (count/sum → SUM,
//     peak → MAX, time_weighted → integral) — done in SQL,
//  3. prices each aggregate per the pricing plane: a custom metric at its
//     declared unit_price with NO markup (10/10); a reserved infra.* /
//     platform.* metric at cost × 12/10 (those rows arrive in PR #10, but the
//     plane logic is implemented),
//  4. snapshots unit_price + the markup multiplier + raw_cost + charged onto
//     usage_aggregates via an idempotent upsert keyed (period, app, module,
//     metric, model, module_version, aggregation_key, dev_served) — a re-run
//     upserts the identical row, never duplicates.
//
// Money is integer micro-dollars, round-half-up; quantity stays NUMERIC.
//
// dev_served (migration 073): the rollup SELECTs group by it, so a module
// tunnelled for part of the period yields TWO rows for one metric. Both are
// priced identically — the developer is shown what the tunnel testing would
// have cost — but only the non-dev_served charge lands in
// RollupSummary.TotalChargedMicros, the figure the charge leg bills. The
// tunnel's total is reported separately as DevServedChargedMicros.
func (s *Service) RollupPeriod(ctx context.Context, accountID uuid.UUID, periodStart, periodEnd time.Time) (*RollupSummary, error) {
	if accountID == uuid.Nil {
		return nil, billing.InvalidInput("account_id required")
	}
	if periodStart.IsZero() || periodEnd.IsZero() || !periodEnd.After(periodStart) {
		return nil, billing.InvalidInput("period_end must be after period_start")
	}

	periodID, err := s.store.OpenPeriodForAccount(ctx, accountID, periodStart, periodEnd)
	if err != nil {
		return nil, billing.Internal("open billing period failed", err)
	}

	raws, err := s.store.RawAggregates(ctx, accountID, periodStart, periodEnd)
	if err != nil {
		return nil, billing.Internal("aggregate usage events failed", err)
	}

	// P (the unified level model's period-length denominator, usage-time-pricing
	// Phase 1) is fixed ONCE per rollup call — every LEVEL row in this period
	// prorates against the SAME whole-period length. Exact big.Rat (nanosecond
	// time.Duration → seconds), never float. periodDays is the matching
	// reproducibility snapshot rendered once, reused on every LEVEL aggregate.
	periodSeconds := periodSecondsRat(periodStart, periodEnd)
	periodDays := ratDecimalString(new(big.Rat).Quo(periodSeconds, big.NewRat(86400, 1)))

	summary := &RollupSummary{
		PeriodID:   periodID,
		Aggregates: make([]MetricAggregate, 0, len(raws)),
	}
	// A closed month keeps the stored price of its lines (closed_month.go).
	var kept map[LineKey]int64
	if !s.nowFn().Before(periodEnd) {
		if kept, err = s.store.StoredLinePrices(ctx, periodID); err != nil {
			return nil, billing.Internal("read stored line prices failed", err)
		}
	}
	for _, raw := range raws {
		// Resolve the per-unit price by (module, metric, model, module_version):
		// task GPU usage resolves its exact admitted model first and never falls
		// back; otherwise a version-stamped event resolves from the immutable
		// metric_version_prices snapshot (migration 044); an infra.ai.* event
		// with no version snapshot carries a model → priced PER MODEL from
		// metric_model_prices, with the catalog row as fallback; every other
		// metric carries model="" → resolved straight from the catalog
		// (migration 018).
		priceMicros, priced, err := s.linePrice(ctx, kept, raw)
		if err != nil {
			if errors.Is(err, ErrTaskGPUModelPrice) {
				return nil, billing.Internal("infra.task.gpu.hours requires an admitted model with a positive active exact price; refusing every fallback for model "+raw.Model, err)
			}
			// A RETIRED per-model price (active=false) must fail the cycle loud,
			// not silently fall back to the cheaper catalog floor and under-bill
			// the retired model. Surface it as a distinct, ops-actionable error.
			if errors.Is(err, ErrInactiveModelPrice) {
				return nil, billing.Internal("infra metric "+raw.Metric+" has a RETIRED per-model price for model "+raw.Model+" (active=false) — re-activate or re-price it in metric_model_prices; refusing to silently bill the catalog fallback", err)
			}
			return nil, billing.Internal("metric price lookup failed", err)
		}

		// Pricing plane: a reserved infra.* / platform.* metric is a
		// platform-billed line marked up 12/10; every other (custom) metric
		// carries the identity 10/10 (no markup — the platform's third-party
		// cut is the dev-side margin-share at settlement).
		num, den := customMarkupNum, customMarkupDen
		if isReservedMetric(raw.Metric) {
			num, den = infraMarkupNum, infraMarkupDen
			// An infra event in the rollup MUST resolve a seeded cost (migration
			// 017's sentinel metric_definitions rows). A custom metric with no
			// catalog price prices to 0 with a warning (the else branch below); a
			// RESERVED metric with no price means migration 017 is missing or was
			// rolled back without re-seeding — the platform incurred the cloud cost
			// but would bill 0 (a silent revenue leak that still marks the cycle
			// invoiced). Fail loud instead so ops catches it, never zero-charge it.
			if !priced {
				return nil, billing.Internal("infra metric "+raw.Metric+" has no seeded price — migration 017 or 018 missing or rolled back", nil)
			}
		} else if !priced {
			// billing-engine#121: a CUSTOM metric with no price anywhere still
			// bills 0 — failing the whole cycle on one developer's missing price
			// would hold every other line of this account hostage — but it is
			// never silent. One warning and one summary entry per distinct
			// (module, metric, module_version) per rollup; cmd/billing-cycle
			// totals them into the run summary.
			key := UnpricedMetric{ModuleID: raw.ModuleID, Metric: raw.Metric, ModuleVersion: raw.ModuleVersion}
			if !slices.Contains(summary.UnpricedCustomMetrics, key) {
				summary.UnpricedCustomMetrics = append(summary.UnpricedCustomMetrics, key)
				slog.WarnContext(ctx, "unpriced custom metric billed 0: no version snapshot, per-model or catalog price resolved",
					"account_id", accountID, "period_id", periodID, "module_id", raw.ModuleID,
					"metric", raw.Metric, "module_version", raw.ModuleVersion,
					"billable_quantity", raw.BillableQuantity)
			}
		}

		// pricedQuantity is the quantity ACTUALLY fed into raw_cost/charged: for
		// peak it is the version's MAX window-prorated by (window_v / P) — a
		// genuinely NEW factor, since peak's pre-this-PR price convention had
		// ZERO time-weighting (see RollupPeakKind's query comment). Every other
		// kind (time_weighted, count, sum) prices its raw billable_quantity
		// UNCHANGED: time_weighted's byte-hours integral is already fully
		// time-weighted (scaling it again would double-normalize — see
		// RollupTimeWeightedKind's query comment), and the additive kinds were
		// never prorated. The PERSISTED billable_quantity (below) always stays
		// the raw, unscaled representative level — proration is pricing-only.
		//
		// KEYED peak (aggregation_key="subject", e.g. monthly active users) is
		// prorated by the SAME factor (core-v2#1665): its per-version line sums
		// the subjects seen under that version, and a subject who stays active
		// across N version handoffs is in all N lines — at 100% each that was N x
		// the period price. Σ window_v == P (RollupKeyedPeakKind), so the same
		// subject across any number of versions totals exactly one period price.
		pricedQuantity := raw.BillableQuantity
		if raw.Kind == usage.KindPeak {
			pricedQuantity, err = prorateLevelQuantity(raw.BillableQuantity, raw.ActiveSeconds, periodSeconds)
			if err != nil {
				return nil, billing.Internal("compute window-prorated peak quantity failed", err)
			}
		}

		// raw_cost = pricedQuantity × unit_price (the un-marked-up cost,
		// snapshotted for reproducibility); charged applies the markup in ONE
		// rounding pass over the full product (NOT a second round on raw_cost)
		// so a fractional quantity bills the single declared round (see
		// chargedMicros).
		rawCost, err := rawCostMicros(pricedQuantity, priceMicros)
		if err != nil {
			return nil, billing.Internal("compute raw cost failed", err)
		}
		charged, err := chargedMicros(pricedQuantity, priceMicros, num, den)
		if err != nil {
			return nil, billing.Internal("compute charged cost failed", err)
		}

		agg := MetricAggregate{
			AppID:         raw.AppID,
			ModuleID:      raw.ModuleID,
			Metric:        raw.Metric,
			Model:         raw.Model,
			ModuleVersion: raw.ModuleVersion,
			// Migration 073. Priced above like every other row — deliberately
			// NOT branched on before pricing: the console needs the real
			// number, and a zero written here would have to be reconciled with
			// the displayed one forever. The exclusion happens at the SUM.
			DevServed:        raw.DevServed,
			Kind:             raw.Kind,
			AggregationKey:   raw.AggregationKey,
			BillableQuantity: raw.BillableQuantity,
			UnitPriceMicros:  priceMicros,
			MarkupNum:        num,
			MarkupDen:        den,
			RawCostMicros:    rawCost,
			ChargedMicros:    charged,
		}
		// active_seconds/period_days (migration 044) are the window-proration
		// reproducibility snapshot: populated only when the rollup actually
		// produced window data for this row (peak/time_weighted via the real
		// SQL) — NULL for the additive kinds and for any row a unit-test fake
		// doesn't wire, matching prorateLevelQuantity's own "" → no-op contract.
		if raw.ActiveSeconds != "" {
			as, pd := raw.ActiveSeconds, periodDays
			agg.ActiveSeconds = &as
			agg.PeriodDays = &pd
		}
		if err := s.store.UpsertUsageAggregate(ctx, periodID, accountID, agg); err != nil {
			return nil, billing.Internal("upsert usage aggregate failed", err)
		}
		summary.Aggregates = append(summary.Aggregates, agg)
		// 🔴 THE ONE SUM THAT DECIDES WHETHER THE PERIOD IS COLLECTABLE. A
		// dev_served line is priced and stored, and it accrues to the SEPARATE
		// DevServedChargedMicros — never to TotalChargedMicros, which is what
		// the arrears leg bills. The two totals are kept apart here (rather
		// than filtered by a later reader) so that anything summing this
		// struct's one obvious field cannot bill a tunnel by accident.
		//
		// Guard the cross-metric sum: each charged is non-negative + int64, so a
		// wrap shows as the sum going DOWN. Per-metric overflow is already caught
		// in chargedMicros; this catches the (impossible-at-real-scale) total.
		if raw.DevServed {
			if summary.DevServedChargedMicros+charged < summary.DevServedChargedMicros {
				return nil, billing.Internal("period dev-served charged total overflows int64 micros", nil)
			}
			summary.DevServedChargedMicros += charged
			continue
		}
		if summary.TotalChargedMicros+charged < summary.TotalChargedMicros {
			return nil, billing.Internal("period charged total overflows int64 micros", nil)
		}
		summary.TotalChargedMicros += charged
	}

	return summary, nil
}

// SettleDevelopers accrues the developer revenue-share ledger for a rolled-up
// period. Per module:
//   - income = Σ charged_micros for the module's metrics in the period,
//   - infra  = COGS = 0 for now (platform-infra COGS lands with PR #10),
//   - margin_share = 15% published / 30% private, from module_visibility,
//     defaulting to private (30%) when unknown so the platform never
//     under-collects on a lagging publish,
//   - platform_take    = round_half_up(margin_share × (income − infra)),
//   - developer_owed   = (income − infra) − platform_take,
//   - status           = 'accrued' (payout deferred to B2B2B; developer_id
//     NULL until a module→developer sync exists).
//
// It must run AFTER RollupPeriod for the same period (income reads
// usage_aggregates). Idempotent: a re-run upserts the identical settlement
// rows keyed (period, module).
func (s *Service) SettleDevelopers(ctx context.Context, accountID, periodID uuid.UUID) (*SettlementSummary, error) {
	if accountID == uuid.Nil {
		return nil, billing.InvalidInput("account_id required")
	}
	if periodID == uuid.Nil {
		return nil, billing.InvalidInput("period_id required")
	}

	incomes, err := s.store.ModuleIncome(ctx, periodID)
	if err != nil {
		return nil, billing.Internal("module income query failed", err)
	}

	summary := &SettlementSummary{
		PeriodID:    periodID,
		Settlements: make([]ModuleSettlement, 0, len(incomes)),
	}
	for _, inc := range incomes {
		vis, found, err := s.store.ModuleVisibility(ctx, inc.ModuleID)
		if err != nil {
			return nil, billing.Internal("module visibility lookup failed", err)
		}
		// Default private (30% take) when the visibility is unknown OR carries
		// an unexpected value — err toward the higher platform take so a lagging
		// publish never under-collects (design §7-B).
		num, den := privateTakeNum, privateTakeDen
		class := usage.VisibilityPrivate
		if found && vis == usage.VisibilityPublished {
			num, den = publishedTakeNum, publishedTakeDen
			class = usage.VisibilityPublished
		}

		const infraMicros = 0 // COGS = 0 until PR #10 ingests platform-infra
		base := inc.IncomeMicros - infraMicros
		if base < 0 {
			base = 0 // defensive: income is Σ of non-negative charges
		}
		take, err := takeMicros(base, num, den)
		if err != nil {
			return nil, billing.Internal("compute platform take failed", err)
		}
		owed := base - take

		set := ModuleSettlement{
			ModuleID:            inc.ModuleID,
			IncomeMicros:        inc.IncomeMicros,
			InfraMicros:         infraMicros,
			MarginShareClass:    class,
			PlatformTakeMicros:  take,
			DeveloperOwedMicros: owed,
		}
		if err := s.store.UpsertDeveloperSettlement(ctx, periodID, accountID, set); err != nil {
			return nil, billing.Internal("upsert developer settlement failed", err)
		}
		summary.Settlements = append(summary.Settlements, set)
	}

	return summary, nil
}

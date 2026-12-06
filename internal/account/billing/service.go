package billing

import (
	"context"
	"log/slog"
	"os"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/mirrorstack-ai/billing-engine/internal/account/credit"
	"github.com/mirrorstack-ai/billing-engine/internal/account/credit/rollout"
	"github.com/mirrorstack-ai/billing-engine/internal/account/creditrecovery"
	"github.com/mirrorstack-ai/billing-engine/internal/account/eligibility"
	"github.com/mirrorstack-ai/billing-engine/internal/account/platformfunded"
	billingstripe "github.com/mirrorstack-ai/billing-engine/internal/shared/stripe"
)

// Service implements the v1 RPC catalog (Ensure, PrepareAddPaymentMethod,
// GetPaymentMethods). It composes a Store (Postgres) and a Stripe Client
// (real Stripe API); both are injected for testability.
type Service struct {
	store         Store
	stripe        billingstripe.Client
	returnURL     string
	walletEnabled bool
	platformOrgs  platformfunded.Set     // PORG; the zero set is empty
	platformUsers platformfunded.UserSet // PUSR; the zero set is empty
	// creditAccess is the account-scoped rollout mutation gate. Production
	// roots install it from the API controller before any public credit RPC can
	// name a wallet object. A nil selector preserves the component-test
	// behavior of WithCreditWallet(true).
	creditAccess    func(uuid.UUID) bool
	creditGate      credit.Gate
	observer        credit.SettlementObserver
	creditPurchases creditrecovery.ManualPurchaseExecutor
	// proposer is the intent seam for the unpaid-retry leg. Nil leaves it
	// on the legacy path.
	proposer          receivableProposer
	creditRecovery    *creditrecovery.RuntimeCapability
	autoTopUpRecovery AutoTopUpRecovery
	// unpaidGrace overrides the UNPAID_GRACE env flag (tests, explicit wiring);
	// nil reads the env. now is the service clock handed to eligibility.
	unpaidGrace *bool
	now         func() time.Time
}

// WithUnpaidGrace pins the unpaid-bill grace (billing-engine#329) on or off,
// overriding the UNPAID_GRACE env flag. Returns the Service for chaining.
func (s *Service) WithUnpaidGrace(enabled bool) *Service {
	s.unpaidGrace = &enabled
	return s
}

// WithClock replaces the service clock (default time.Now). Tests only.
func (s *Service) WithClock(now func() time.Time) *Service {
	s.now = now
	return s
}

// unpaidGraceEnabled: UNPAID_GRACE=on enables the grace; unset or anything else
// is off (the default) and performs no extra query.
func (s *Service) unpaidGraceEnabled() bool {
	if s.unpaidGrace != nil {
		return *s.unpaidGrace
	}
	return os.Getenv("UNPAID_GRACE") == "on"
}

func (s *Service) clock() time.Time {
	if s.now != nil {
		return s.now()
	}
	return time.Now()
}

// NewService wires a Service. store and stripe are required; passing
// nil panics at the first call site. returnURL is the post-confirmation
// redirect target for the setup-mode Checkout Session (the frontend
// billing page); elements mode requires it.
func NewService(store Store, stripe billingstripe.Client, returnURL string) *Service {
	return &Service{store: store, stripe: stripe, returnURL: returnURL}
}

// WithPlatformOrgs installs PORG (internal/account/platformfunded). The default
// empty set changes nothing; GetServiceStatus consults it FIRST for an org, so a
// PORG org is never blocked, whatever account rows exist for it.
func (s *Service) WithPlatformOrgs(set platformfunded.Set) *Service {
	s.platformOrgs = set
	return s
}

// WithPlatformUsers installs PUSR (internal/account/platformfunded, #387). The
// default empty set changes nothing; GetServiceStatus consults it FIRST for a
// user, so a PUSR user is never blocked, whatever account rows exist for it.
// No other gate on this Service reads it.
func (s *Service) WithPlatformUsers(set platformfunded.UserSet) *Service {
	s.platformUsers = set
	return s
}

// WithCreditWallet enables access to the migration-048 credit-wallet schema.
// It defaults to false so callers must opt in only after the startup capability
// probe succeeds. Returns the Service for chaining.
func (s *Service) WithCreditWallet(enabled bool) *Service {
	s.walletEnabled = enabled
	return s
}

// WithCreditAccess installs the account-scoped rollout selector used by every
// explicit wallet RPC. The selector must be side-effect free; returning false
// prevents all migration-048/049 store calls for that account.
func (s *Service) WithCreditAccess(access func(uuid.UUID) bool) *Service {
	s.creditAccess = access
	return s
}

func (s *Service) creditEnabledFor(accountID uuid.UUID) bool {
	if !s.walletEnabled || accountID == uuid.Nil {
		return false
	}
	return s.creditAccess == nil || s.creditAccess(accountID)
}

// WithCreditCoordinator attaches the runtime wallet gate and the best-effort
// post-settlement observer. It is inert unless WithCreditWallet(true) is also
// set after the fail-closed schema capability probe.
func (s *Service) WithCreditCoordinator(gate credit.Gate, observer credit.SettlementObserver) *Service {
	s.creditGate = gate
	s.observer = observer
	return s
}

// WithCreditPurchaseExecutor installs the resource-authoritative manual
// purchase state machine. Production wires it regardless of rollout mode so a
// previously authorized Finish can reconcile paid money after rollout is
// disabled or the account leaves the selected cohort.
func (s *Service) WithCreditPurchaseExecutor(executor creditrecovery.ManualPurchaseExecutor) *Service {
	s.creditPurchases = executor
	return s
}

// WithCreditRecoveryCapability installs the lazy catalog-only base-048 plus
// exact-049 guard for already-authorized manual purchase recovery.
// Construction itself never probes.
func (s *Service) WithCreditRecoveryCapability(
	capability *creditrecovery.RuntimeCapability,
) *Service {
	s.creditRecovery = capability
	return s
}

// Ensure is the read-only gate. Pure DB read; no Stripe API call;
// no DB write. Returns response.Missing populated for each requested
// capability the user does not have.
//
// Caller specifies what to verify via req.Require. Default (empty
// Require) checks payment_method only — PaaS/BaaS first. Subscription
// is currently a v1 stub: req.Require containing "subscription"
// always returns "subscription" in Missing because the subscriptions
// table doesn't yet ship; this is honest behavior, not a bug. Real
// subscription checks land when ms_billing.subscriptions ships in v2.
//
// Note: a missing user row in ms_account.users is NOT detected here —
// billing-engine doesn't have authoritative read access to that table.
// The user_id is treated as opaque; if the caller passes a non-existent
// UUID, Ensure simply returns Missing: ["billing_account"]. api-platform
// is responsible for resolving the user before invoking Ensure.
func (s *Service) Ensure(ctx context.Context, req EnsureRequest) (*EnsureResponse, error) {
	if err := validateOwner(req.UserID, req.OrgID); err != nil {
		return nil, err
	}

	// Default + validate the Require list. Capability is a typed string,
	// so unknown values from in-process callers can't compile; the
	// runtime validation here catches JSON-deserialized requests that
	// might carry arbitrary strings from across the lambda.Invoke boundary.
	require := req.Require
	if len(require) == 0 {
		require = []Capability{RequirePaymentMethod}
	}
	for _, r := range require {
		if r != RequirePaymentMethod && r != RequireSubscription && r != RequireNotDelinquent {
			return nil, InvalidInput("unknown require: " + string(r))
		}
	}

	resp := &EnsureResponse{Missing: []string{}}

	// Missing billing account short-circuits: per-capability checks need
	// account_id. The org leg resolves through the FUNDING gate (designation +
	// activation) — an org that never designated has no billing capability.
	var accountID uuid.UUID
	var found bool
	var err error
	if req.OrgID != uuid.Nil {
		accountID, found, err = s.store.ResolveOrgFundedAccount(ctx, req.OrgID)
	} else {
		accountID, found, err = s.store.AccountByUser(ctx, req.UserID)
	}
	if err != nil {
		return nil, Internal("account lookup failed", err)
	}
	if !found {
		resp.Missing = append(resp.Missing, MissingBillingAccount)
		return resp, nil
	}

	// Per-capability checks. Order is fixed (PM before subscription) so
	// the Missing slice is deterministic regardless of Require ordering.
	if slices.Contains(require, RequirePaymentMethod) {
		// The payment_method capability checks the FUNDING account (org-billing
		// D1): a sponsor-funded org account owns no PM rows — the sponsor's
		// does. User principals fund themselves, so they skip the hop (the SQL
		// is provably identity for a non-org account).
		fundingID := accountID
		if req.OrgID != uuid.Nil {
			fundingID, err = s.store.ChargeFundingAccount(ctx, accountID)
			if err != nil {
				return nil, Internal("funding account lookup failed", err)
			}
		}
		hasPM, err := s.store.HasUsablePaymentMethod(ctx, fundingID)
		if err != nil {
			return nil, Internal("payment-method lookup failed", err)
		}
		if !hasPM {
			resp.Missing = append(resp.Missing, MissingPaymentMethod)
		}
	}
	if slices.Contains(require, RequireNotDelinquent) {
		// Delinquency is DERIVED from the invoices mirror: an open or
		// uncollectible invoice means a charge has been attempted and not
		// collected. This only SURFACES the past-due signal; the collection
		// POLICY (grace/suspend/force-prepaid, risk-graded) is PR #9 — do NOT
		// add enforcement here.
		delinquent, err := s.store.HasUnpaidInvoice(ctx, accountID)
		if err != nil {
			return nil, Internal("delinquency lookup failed", err)
		}
		if delinquent {
			resp.Missing = append(resp.Missing, MissingDelinquent)
		}
	}
	if slices.Contains(require, RequireSubscription) {
		// v1: subscriptions table not yet shipped; always missing.
		resp.Missing = append(resp.Missing, MissingSubscription)
	}
	return resp, nil
}

// PrepareAddPaymentMethod implements the one-shot setup flow:
//  1. INSERT or SELECT the accounts row (idempotent on user_id).
//  2. If no Stripe Customer yet: create one and persist its ID.
//  3. Create a fresh setup-mode Checkout Session and return its
//     client_secret.
//
// Failure mode: step 2's "create then persist" pair is non-atomic. If
// CreateCustomer succeeds but SetStripeCustomer fails, an orphan Stripe
// Customer exists with no DB row pointing at it. Operational recovery
// via Stripe metadata reconciliation (metadata.billing_account_id is
// stable); not addressed in the v1 handler.
func (s *Service) PrepareAddPaymentMethod(ctx context.Context, req PrepareAddPaymentMethodRequest) (*PrepareAddPaymentMethodResponse, error) {
	if err := validateOwner(req.UserID, req.OrgID); err != nil {
		return nil, err
	}

	accountID, stripeCustomerID, err := s.ensureOwnerAccount(ctx, req.UserID, req.OrgID)
	if err != nil {
		return nil, Internal("ensure account failed", err)
	}

	if stripeCustomerID == "" {
		// First paid action for this user — create the Stripe Customer
		// carrying the account email (Stripe needs it to confirm the
		// setup-mode Checkout Session).
		cust, err := s.stripe.CreateCustomer(ctx, accountID.String(), req.Email)
		if err != nil {
			return nil, StripeError("create customer failed", err)
		}
		stripeCustomerID = cust.ID
		if err := s.store.SetStripeCustomer(ctx, accountID, stripeCustomerID); err != nil {
			// DB write failure, not a Stripe API failure — INTERNAL is
			// the honest code. The orphan-Customer recovery path is
			// covered by the operational reconciliation job; the caller's
			// retry is also safe (row exists; second attempt reuses it).
			return nil, Internal("persist stripe_customer_id failed", err)
		}
	} else if req.Email != "" {
		// Existing Customer (possibly created before email capture):
		// backfill the email so the Checkout Session can be confirmed.
		// Idempotent when the email is already set.
		if err := s.stripe.UpdateCustomerEmail(ctx, stripeCustomerID, req.Email); err != nil {
			return nil, StripeError("update customer email failed", err)
		}
	}

	session, err := s.stripe.CreateCheckoutSession(ctx, stripeCustomerID, s.returnURL)
	if err != nil {
		return nil, StripeError("create checkout session failed", err)
	}
	return &PrepareAddPaymentMethodResponse{
		BillingAccountID: accountID,
		ClientSecret:     session.ClientSecret,
	}, nil
}

// StartAddPaymentMethod opens an add-card attempt and returns the
// durable request_id the frontend polls against. Logical sequence:
//
//  1. Ensure the accounts row (idempotent on user_id).
//  2. Create the Stripe Customer if absent (one-shot, persisted).
//  3. INSERT a pending row in ms_billing.add_card_requests.
//  4. CreateCheckoutSession (setup mode); the response expands
//     setup_intent so we read its id immediately.
//  5. Stamp setup_intent_id onto the request row so the webhook can
//     correlate setup_intent.succeeded back here.
//
// Failure modes are bounded:
//   - Steps 1–2 share the orphan-Customer recovery path as
//     PrepareAddPaymentMethod (metadata.billing_account_id anchor).
//   - Step 5 failing after 4 succeeds leaves a pending row with no
//     setup_intent_id; the row is harmless (frontend's poll returns
//     pending until the 24h TTL purge picks it up) but a retry would
//     create a fresh request, which is fine.
func (s *Service) StartAddPaymentMethod(ctx context.Context, req StartAddPaymentMethodRequest) (*StartAddPaymentMethodResponse, error) {
	if err := validateOwner(req.UserID, req.OrgID); err != nil {
		return nil, err
	}

	accountID, stripeCustomerID, err := s.ensureOwnerAccount(ctx, req.UserID, req.OrgID)
	if err != nil {
		return nil, Internal("ensure account failed", err)
	}

	if stripeCustomerID == "" {
		// First paid action for this user — create the Stripe Customer
		// carrying the account email (Stripe needs it to confirm the
		// setup-mode Checkout Session).
		cust, err := s.stripe.CreateCustomer(ctx, accountID.String(), req.Email)
		if err != nil {
			return nil, StripeError("create customer failed", err)
		}
		stripeCustomerID = cust.ID
		if err := s.store.SetStripeCustomer(ctx, accountID, stripeCustomerID); err != nil {
			return nil, Internal("persist stripe_customer_id failed", err)
		}
	} else if req.Email != "" {
		// Existing Customer (possibly created before email capture):
		// backfill the email so the Checkout Session can be confirmed.
		// Idempotent when the email is already set.
		if err := s.stripe.UpdateCustomerEmail(ctx, stripeCustomerID, req.Email); err != nil {
			return nil, StripeError("update customer email failed", err)
		}
	}

	requestID, err := s.store.InsertAddCardRequest(ctx, accountID)
	if err != nil {
		return nil, Internal("insert add-card request failed", err)
	}

	session, err := s.stripe.CreateCheckoutSession(ctx, stripeCustomerID, s.returnURL)
	if err != nil {
		return nil, StripeError("create checkout session failed", err)
	}

	// The session expands setup_intent; the inner *SetupIntent is
	// the one Stripe will emit setup_intent.succeeded for. Defensive
	// nil-check: stripe-go has marked SetupIntent optional historically.
	if session.SetupIntent != nil && session.SetupIntent.ID != "" {
		active, err := s.store.SetAddCardRequestSetupIntent(ctx, requestID, session.SetupIntent.ID)
		if err != nil {
			return nil, Internal("persist setup_intent_id failed", err)
		}
		if !active {
			return nil, Unavailable("add-card request is no longer active")
		}
	}

	return &StartAddPaymentMethodResponse{
		RequestID:        requestID,
		BillingAccountID: accountID,
		ClientSecret:     session.ClientSecret,
	}, nil
}

// FinishAddPaymentMethod returns the current resolution status of an
// add-card request. The frontend polls this endpoint; the webhook
// (setup_intent.succeeded + payment_method.attached) is what flips
// the row from pending → completed / duplicate / failed.
//
// Ownership is enforced by joining account_id to the user's account:
// a user can only read requests they themselves started. A request_id
// that doesn't belong to the caller (or doesn't exist) returns 404
// rather than leaking existence to a different user.
func (s *Service) FinishAddPaymentMethod(ctx context.Context, req FinishAddPaymentMethodRequest) (*FinishAddPaymentMethodResponse, error) {
	if err := validateOwner(req.UserID, req.OrgID); err != nil {
		return nil, err
	}
	if req.RequestID == uuid.Nil {
		return nil, InvalidInput("request_id required")
	}

	accountID, found, err := s.ownerAccount(ctx, req.UserID, req.OrgID)
	if err != nil {
		return nil, Internal("account lookup failed", err)
	}
	if !found {
		return nil, NotFound("add-card request not found")
	}

	row, err := s.store.GetAddCardRequest(ctx, req.RequestID, accountID)
	if err != nil {
		return nil, Internal("get add-card request failed", err)
	}
	if row == nil {
		return nil, NotFound("add-card request not found")
	}

	return &FinishAddPaymentMethodResponse{
		Status:        row.Status,
		PaymentMethod: row.PaymentMethod,
		FailureCode:   row.FailureCode,
	}, nil
}

// GetPaymentMethods returns the user's active payment methods.
// Returns an empty slice (not nil, not an error) when the user has
// no accounts row or no methods attached.
func (s *Service) GetPaymentMethods(ctx context.Context, req GetPaymentMethodsRequest) (*GetPaymentMethodsResponse, error) {
	if err := validateOwner(req.UserID, req.OrgID); err != nil {
		return nil, err
	}

	accountID, found, err := s.ownerAccount(ctx, req.UserID, req.OrgID)
	if err != nil {
		return nil, Internal("account lookup failed", err)
	}
	if !found {
		return &GetPaymentMethodsResponse{PaymentMethods: []PaymentMethod{}}, nil
	}

	methods, err := s.store.ListPaymentMethods(ctx, accountID)
	if err != nil {
		return nil, Internal("list payment methods failed", err)
	}
	s.backfillCardCountries(ctx, methods)
	return &GetPaymentMethodsResponse{PaymentMethods: methods}, nil
}

// backfillCardCountries fills card_country (migration 074) for mirror rows
// attached before the column existed: one Stripe read per unfilled row, then
// the value is durable and the read never asks again. The bill read's
// tax ESTIMATE keys on the default card's issuing country (core-v2#250), so
// without this fill every pre-074 account would read as "tax not configured"
// until its owner re-attached a card.
//
// Every failure is logged and swallowed: listing payment methods must never
// depend on Stripe being reachable, and a missing country is a legitimate,
// explicit state (not_configured), not an error.
func (s *Service) backfillCardCountries(ctx context.Context, methods []PaymentMethod) {
	if s.stripe == nil {
		return
	}
	for i := range methods {
		if methods[i].CardCountry != "" {
			continue
		}
		country, err := s.stripe.PaymentMethodCardCountry(ctx, methods[i].StripePaymentMethodID)
		if err != nil {
			slog.WarnContext(ctx, "card country backfill: stripe read failed",
				"payment_method_id", methods[i].ID, "error", err)
			continue
		}
		if country == "" {
			continue
		}
		if err := s.store.SetPaymentMethodCardCountry(ctx, methods[i].StripePaymentMethodID, country); err != nil {
			slog.WarnContext(ctx, "card country backfill: store write failed",
				"payment_method_id", methods[i].ID, "error", err)
			continue
		}
		methods[i].CardCountry = country
	}
}

// GetServiceStatus is the read behind the platform's service-block gate: it
// returns whether the account's services should be BLOCKED on payment standing
// (no usable non-fraud card, a failed first charge, a failed-charge streak
// >= 2, or >= 2 unpaid invoices — funding-gates design, DECIDED 2026-07-11),
// per internal/account/eligibility. Read-only; never touches Stripe.
//
// Owner is a user XOR an org. A user with no billing account yet has no card
// on file, so the gate blocks on the card requirement (ReasonNoUsableCard)
// rather than 404-ing — the caller reads one Blocked flag and never has to
// special-case "not set up". An ORG resolves through its funding designation
// (ResolveOrgFundedAccount); an org without a resolvable designation gets the
// SAME blocked-on-card verdict — no funding, no standing. A resolved account
// gathers the signals from the store and hands them to the pure Evaluate; a
// sponsor-funded org's CARD signal is read on the FUNDING account (the
// sponsor owns the cards — the same hop the charge legs apply), while the
// invoice-derived signals stay on the org's own account (invoices are
// attributed there regardless of who pays).
func (s *Service) GetServiceStatus(ctx context.Context, req GetServiceStatusRequest) (*GetServiceStatusResponse, error) {
	if err := validateOwner(req.UserID, req.OrgID); err != nil {
		return nil, err
	}

	// PORG (platformfunded) is tested FIRST: the platform carries this org's
	// funding, so the card, funding and delinquency signals of whatever account
	// rows exist for it (a card-less one included) never block it. An org
	// outside PORG takes the ordinary path below, unchanged.
	if req.OrgID != uuid.Nil && s.platformOrgs.Funded(req.OrgID) {
		platformfunded.Audit(ctx, platformfunded.GateServiceState, req.OrgID)
		return serviceStatusResponse(eligibility.Verdict{Reason: eligibility.ReasonEligible}), nil
	}
	// PUSR (#387), the same rule for a user (owner is a user XOR an org): a
	// listed user is eligible before any account lookup; every other user
	// takes the ordinary path below, unchanged.
	if req.UserID != uuid.Nil && s.platformUsers.Funded(req.UserID) {
		platformfunded.AuditUser(ctx, platformfunded.GateServiceState, req.UserID)
		return serviceStatusResponse(eligibility.Verdict{Reason: eligibility.ReasonEligible}), nil
	}

	var accountID uuid.UUID
	var found bool
	var err error
	if req.OrgID != uuid.Nil {
		accountID, found, err = s.store.ResolveOrgFundedAccount(ctx, req.OrgID)
	} else {
		accountID, found, err = s.store.AccountByUser(ctx, req.UserID)
	}
	if err != nil {
		return nil, Internal("account lookup failed", err)
	}
	if !found {
		// No account (or unfunded org) ⇒ no card ⇒ blocked on the
		// (unconditional) card gate.
		return serviceStatusResponse(eligibility.Verdict{
			Blocked: true,
			Reason:  eligibility.ReasonNoUsableCard,
			Reasons: []eligibility.Reason{eligibility.ReasonNoUsableCard},
		}), nil
	}

	sig, err := s.store.ServiceBlockSignals(ctx, accountID)
	if err != nil {
		return nil, Internal("service-block signals read failed", err)
	}
	if req.OrgID != uuid.Nil {
		// Sponsor hop: a sponsor-funded org account owns no PM rows — its
		// usable-card signal lives on the funding account. Identity for
		// funding='org' accounts, so the extra read is skipped then.
		fundingID, err := s.store.ChargeFundingAccount(ctx, accountID)
		if err != nil {
			return nil, Internal("funding account lookup failed", err)
		}
		if fundingID != accountID {
			fsig, err := s.store.ServiceBlockSignals(ctx, fundingID)
			if err != nil {
				return nil, Internal("funding service-block signals read failed", err)
			}
			sig.UsableCardCount = fsig.UsableCardCount
		}
	}
	unpaid, err := s.store.UnpaidInvoiceCount(ctx, accountID)
	if err != nil {
		return nil, Internal("unpaid invoice count read failed", err)
	}
	signals := eligibility.Signals{
		UsableNonFraudCardCount: sig.UsableCardCount,
		FirstCharge:             firstChargeState(sig.FirstChargeStatus),
		FailedChargeStreak:      sig.FailedChargeStreak,
		UnpaidInvoiceCount:      unpaid,
	}
	verdict := eligibility.Evaluate(signals)
	if verdict.Blocked && s.unpaidGraceEnabled() {
		// 14-day unpaid-bill grace (billing-engine#329): only a blocked verdict
		// can change, so an eligible account costs no extra read. The episode is
		// on the account the invoice-derived signals use.
		signals.GraceEnabled = true
		signals.Now = s.clock()
		ep, open, err := s.store.OpenUnpaidEpisode(ctx, accountID)
		if err != nil {
			return nil, Internal("unpaid episode read failed", err)
		}
		if open {
			signals.UnpaidNoticeSentAt = ep.NoticeSentAt
		}
		verdict = eligibility.Evaluate(signals)
	}
	if s.walletEnabled && s.creditGate != nil {
		out := false
		var gateErr error
		if additive, ok := s.creditGate.(interface {
			EvaluateStanding(context.Context, uuid.UUID, bool) rollout.BooleanResult
		}); ok {
			result := additive.EvaluateStanding(ctx, accountID, verdict.Blocked)
			out = result.Err == nil && result.Decision.Enforced() && result.Wallet
			gateErr = result.Err
		} else {
			out, gateErr = s.creditGate.OutOfCredits(ctx, accountID)
		}
		if gateErr != nil {
			slog.ErrorContext(ctx, "credit gate unavailable; preserving legacy verdict",
				"account_id", accountID, "error", gateErr)
		} else if out {
			if !verdict.Blocked {
				verdict.Blocked = true
				verdict.Reason = eligibility.ReasonOutOfCredits
				verdict.GraceEndsAt = nil // the wallet gate blocks at once, no grace end
			}
			verdict.Reasons = append(verdict.Reasons, eligibility.ReasonOutOfCredits)
		}
	}
	return serviceStatusResponse(verdict), nil
}

// firstChargeState maps the earliest real invoice's Stripe status (from
// ServiceBlockSignals) to the eligibility enum. The query already excludes
// draft/void, so only paid/open/uncollectible/"" reach here; "" (no charge yet)
// and any unrecognized status fall through to FirstChargeNone (graced).
func firstChargeState(status string) eligibility.FirstChargeState {
	switch status {
	case "paid":
		return eligibility.FirstChargeSucceeded
	case "open":
		return eligibility.FirstChargePending
	case "uncollectible":
		return eligibility.FirstChargeFailed
	default:
		return eligibility.FirstChargeNone
	}
}

// serviceStatusResponse serializes an eligibility.Verdict into the wire
// response, stringifying the Reason codes. An eligible verdict carries an empty
// Reasons slice, which the omitempty tag drops from the JSON.
func serviceStatusResponse(v eligibility.Verdict) *GetServiceStatusResponse {
	reasons := make([]string, len(v.Reasons))
	for i, r := range v.Reasons {
		reasons[i] = string(r)
	}
	resp := &GetServiceStatusResponse{
		Blocked:     v.Blocked,
		Reason:      string(v.Reason),
		Reasons:     reasons,
		BlockReason: blockReason(v.Reason),
	}
	if v.GraceEndsAt != nil {
		resp.GraceEndsAt = v.GraceEndsAt.UTC().Format(time.RFC3339)
	}
	return resp
}

func blockReason(reason eligibility.Reason) string {
	switch reason {
	case eligibility.ReasonOutOfCredits:
		return "out_of_credits"
	case eligibility.ReasonNoUsableCard, eligibility.ReasonFirstChargeFailed:
		return "card_gate"
	case eligibility.ReasonTooManyFailures, eligibility.ReasonUnpaidInvoices:
		return "streak_gate"
	default:
		return ""
	}
}

// DetachPaymentMethod detaches a saved card from the user's Stripe
// Customer. Ownership is enforced via PaymentMethodTarget — the PM must
// belong to the caller's account. The mirror row is soft-deleted
// asynchronously by the payment_method.detached webhook.
//
// Refuses to remove the default card: detaching it on Stripe clears
// invoice_settings.default_payment_method (account ends up with no
// default → next invoice fails with no_payment_method). The UI never
// surfaces the option, and an INVALID_INPUT here makes the constraint
// authoritative against direct API callers too. To remove the current
// default, set another card as default first.
func (s *Service) DetachPaymentMethod(ctx context.Context, req DetachPaymentMethodRequest) (*DetachPaymentMethodResponse, error) {
	if err := validateOwner(req.UserID, req.OrgID); err != nil {
		return nil, err
	}
	if req.PaymentMethodID == uuid.Nil {
		return nil, InvalidInput("payment_method_id required")
	}
	stripePMID, _, isDefault, found, err := s.paymentMethodTarget(ctx, req.UserID, req.OrgID, req.PaymentMethodID)
	if err != nil {
		return nil, Internal("payment method lookup failed", err)
	}
	if !found {
		return nil, NotFound("payment method not found")
	}
	if isDefault {
		return nil, InvalidInput("cannot remove default payment method; set another card as default first")
	}
	if err := s.stripe.DetachPaymentMethod(ctx, stripePMID); err != nil {
		return nil, StripeError("detach payment method failed", err)
	}
	return &DetachPaymentMethodResponse{}, nil
}

// SetDefaultPaymentMethod points the user's Stripe Customer
// invoice-settings default at the given card. Ownership-checked as above;
// is_default is synced asynchronously by the customer.updated webhook.
func (s *Service) SetDefaultPaymentMethod(ctx context.Context, req SetDefaultPaymentMethodRequest) (*SetDefaultPaymentMethodResponse, error) {
	if err := validateOwner(req.UserID, req.OrgID); err != nil {
		return nil, err
	}
	if req.PaymentMethodID == uuid.Nil {
		return nil, InvalidInput("payment_method_id required")
	}
	stripePMID, stripeCustomerID, _, found, err := s.paymentMethodTarget(ctx, req.UserID, req.OrgID, req.PaymentMethodID)
	if err != nil {
		return nil, Internal("payment method lookup failed", err)
	}
	if !found {
		return nil, NotFound("payment method not found")
	}
	if err := s.stripe.SetDefaultPaymentMethod(ctx, stripeCustomerID, stripePMID); err != nil {
		return nil, StripeError("set default payment method failed", err)
	}
	return &SetDefaultPaymentMethodResponse{}, nil
}

// validateOwner enforces the exactly-one owner-principal contract shared by
// Ensure and every payment-method RPC: a user XOR an org.
func validateOwner(userID, orgID uuid.UUID) error {
	if userID == uuid.Nil && orgID == uuid.Nil {
		return InvalidInput("user_id or org_id required")
	}
	if userID != uuid.Nil && orgID != uuid.Nil {
		return InvalidInput("user_id and org_id are mutually exclusive")
	}
	return nil
}

// ownerAccount resolves the EXISTING account for a (user XOR org) principal —
// the read-path twin of ensureOwnerAccount. The org leg resolves by row
// EXISTENCE (AccountByOrg), not by funding: cards are manageable while a
// funding='org' designation awaits its first bind.
func (s *Service) ownerAccount(ctx context.Context, userID, orgID uuid.UUID) (uuid.UUID, bool, error) {
	if orgID != uuid.Nil {
		return s.store.AccountByOrg(ctx, orgID)
	}
	return s.store.AccountByUser(ctx, userID)
}

// ensureOwnerAccount get-or-creates the account for a (user XOR org)
// principal — the write-path resolution the add-card flows use.
func (s *Service) ensureOwnerAccount(ctx context.Context, userID, orgID uuid.UUID) (uuid.UUID, string, error) {
	if orgID != uuid.Nil {
		return s.store.EnsureOrgAccount(ctx, orgID)
	}
	return s.store.EnsureAccount(ctx, userID)
}

// paymentMethodTarget dispatches the detach / set-default ownership gate to
// the user or org twin.
func (s *Service) paymentMethodTarget(ctx context.Context, userID, orgID, paymentMethodID uuid.UUID) (stripePMID, stripeCustomerID string, isDefault, found bool, err error) {
	if orgID != uuid.Nil {
		return s.store.PaymentMethodTargetForOrg(ctx, orgID, paymentMethodID)
	}
	return s.store.PaymentMethodTarget(ctx, userID, paymentMethodID)
}

// receivableProposer is the narrow seam the unpaid-retry leg proposes through.
//
// 🔴 IT NEEDS A SOURCE, WHICH IS WHY THIS LEG WAS LAST. §6's
// collect_receivable is CollectRemainderOf(source): it links to a SOURCE
// INTENT and collects what is left of it. An invoice the intent rail never
// raised has no source to link to, so there is nothing to propose — the leg
// keeps the legacy path for those, exactly as every other leg keeps it for a
// charge that already reached the provider.
//
// Declared here rather than imported so this package does not depend on the
// intent packages when the seam is unwired.
type receivableProposer interface {
	// SourceIntentFor answers which intent a provider object settled. Not
	// found is the ordinary case: every unpaid invoice in production predates
	// the rail.
	SourceIntentFor(ctx context.Context, providerReference string) (string, bool, error)
	// ProposeReceivable seals a receivable for what is still owed on the
	// source, linked to it.
	ProposeReceivable(ctx context.Context, sourceDigest, accountID string, remainderMicros int64) (string, error)
}

// WithReceivableProposer cuts the unpaid-retry leg over to the intent path.
//
// 🔴 Arming it does NOT stop this leg collecting. Unlike the other five, it
// changes behaviour only for invoices the intent rail itself raised — of which
// there are none until the rail is enabled. That is not a hedge: it is what
// makes this leg's cutover safe to land before the others are armed, and it is
// why the leg could not be routed at all until a settlement recorded which
// provider object it moved through (migration 069).
func (s *Service) WithReceivableProposer(p receivableProposer) *Service {
	s.proposer = p
	return s
}

// ReceivableProposerArmed reports whether the seam is attached.
func (s *Service) ReceivableProposerArmed() bool { return s.proposer != nil }

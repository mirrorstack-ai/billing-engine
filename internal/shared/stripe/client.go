package stripe

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	stripego "github.com/stripe/stripe-go/v85"
	stripeclient "github.com/stripe/stripe-go/v85/client"
	stripewebhook "github.com/stripe/stripe-go/v85/webhook"
)

// NewClient returns a Client backed by the real Stripe API. The
// returned client uses an isolated *client.API instance (rather than
// stripe-go's package-level stripego.Key) so multiple secret keys
// can coexist if billing-engine ever runs against test + live in
// the same process (it currently doesn't, but the API supports it).
//
// secretKey is required; an empty string causes Stripe SDK calls to
// fail at the next API request with an authentication error. Callers
// should fail-fast at startup if the secret is empty.
func NewClient(secretKey string) Client {
	return newRealClient(secretKey)
}

// NewCreditPurchaseClient returns the exact invoice/item/payment-read surface
// used by manual wallet purchase reconciliation.
func NewCreditPurchaseClient(secretKey string) CreditPurchaseClient {
	return newRealClient(secretKey)
}

// NewAutoTopUpClient returns the selected-card invoice surface used by the
// durable auto-top-up executor. It uses the same isolated Stripe API client as
// NewClient but exposes only the operations whose params the financial flow
// constrains.
func NewAutoTopUpClient(secretKey string) AutoTopUpClient {
	return newRealClient(secretKey)
}

// maxNetworkRetries is zero deliberately.
//
// docs/SECURITY.md §2 records the gap this closes: "The current Stripe
// client initializes stripe-go's default backend without overriding its
// nonzero automatic network-retry setting. One apparent SDK mutation
// may submit multiple HTTP writes after an ambiguous transport
// failure."
//
// stripe-go defaults to DefaultMaxNetworkRetries = 2 (stripe.go:50), so
// a single call to a method in this file could put three write requests
// on the wire while the caller sees one return value. Six of this
// client's mutations take no idempotency key at all — PayInvoice,
// DeleteDraftInvoice, DetachPaymentMethod, SetDefaultPaymentMethod,
// UpdateCustomerEmail, CreateCheckoutSession — so for
// those the provider has nothing to deduplicate on but its own resource
// semantics.
//
// The tradeoff is real and taken knowingly: reads lose the SDK's
// retries too. That is the safer half of the trade. A read that fails
// is retried by its caller or by the next scheduled run, whereas a
// write retried inside the SDK is invisible to every control here — it
// happens below the layer that counts provider mutations, so neither
// the inventory in internal/architecture nor the recorder in stripetest
// can see the second request.
//
// The target in docs/SECURITY.md is narrower: retries zero on the
// WRITERS specifically. Splitting read and write backends is the
// provider-port work of docs/DESIGN.md §9; until then one setting
// covers both, and this is the direction that fails safe.
const maxNetworkRetries int64 = 0

// stripeHTTPTimeout is how long one call waits for Stripe: well under the 60
// seconds the payment event consumer may run, so that a slow answer is an error
// the caller handles. stripe-go's own default is 80 seconds.
const stripeHTTPTimeout = 20 * time.Second

// KeyLivemode tells whether a Stripe API key is a live-mode key. It is a prefix
// allow-list: a form nobody expected is an error, never a guess. The error never
// carries any part of the key.
func KeyLivemode(secretKey string) (bool, error) {
	switch {
	case strings.HasPrefix(secretKey, "sk_live_"), strings.HasPrefix(secretKey, "rk_live_"):
		return true, nil
	case strings.HasPrefix(secretKey, "sk_test_"), strings.HasPrefix(secretKey, "rk_test_"):
		return false, nil
	}
	return false, errors.New("stripe: unknown API key form (want sk_live_, rk_live_, sk_test_ or rk_test_)")
}

// newRealClient builds an isolated Stripe API client whose transport
// behaviour is stated rather than inherited.
// NewIntentClient returns the narrow surface the intent executor's
// provider adapter needs.
func NewIntentClient(secretKey string) IntentClient {
	return newRealClient(secretKey)
}

func newRealClient(secretKey string) *realClient {
	sc := &stripeclient.API{}
	sc.Init(secretKey, newBackends())
	return &realClient{sc: sc}
}

// newBackends configures every stripe-go backend explicitly.
//
// The point is that the values become a decision. Passing nil — which
// is what this file did — takes whatever the SDK's defaults happen to
// be, and one of those defaults is what docs/SECURITY.md §2 had to
// write a gap row about.
func newBackends() *stripego.Backends {
	config := &stripego.BackendConfig{
		MaxNetworkRetries: stripego.Int64(maxNetworkRetries),
		HTTPClient:        newHTTPClient(),
	}
	// All four, not the two this code first set. stripe-go's Backends
	// struct carries API, Connect, Uploads and MeterEvents, and a nil
	// field is filled in from the SDK's defaults — which is where the
	// nonzero retry count lives. Setting two left the other two
	// retrying, so the configuration read as explicit while half of it
	// was still inherited.
	return &stripego.Backends{
		API:         stripego.GetBackendWithConfig(stripego.APIBackend, config),
		Connect:     stripego.GetBackendWithConfig(stripego.ConnectBackend, config),
		Uploads:     stripego.GetBackendWithConfig(stripego.UploadsBackend, config),
		MeterEvents: stripego.GetBackendWithConfig(stripego.MeterEventsBackend, config),
	}
}

// newHTTPClient refuses redirects.
//
// docs/SECURITY.md §2's target for a provider writer is "retries to
// zero, disable redirects, and fence/count the actual outbound request
// before reporting ready". A followed redirect re-sends the request
// body to a host the code never named, which for a write means a
// mutation dispatched somewhere nobody reviewed. Stripe's API does not
// redirect, so refusing one costs nothing and removes the case where it
// starts to.
func newHTTPClient() *http.Client {
	return &http.Client{
		Timeout: stripeHTTPTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

type realClient struct {
	sc *stripeclient.API
}

// timeNow is the clock of the customer key.
var timeNow = time.Now

// customerConflictWaits are the pauses before the same customer create is sent
// again after a 409, about 8 seconds in all.
var customerConflictWaits = []time.Duration{
	250 * time.Millisecond, 500 * time.Millisecond, time.Second, 2 * time.Second, 4 * time.Second,
}

// CreateCustomer creates a Stripe Customer carrying our canonical
// metadata anchor (billing_account_id). The metadata is what makes
// owner-migration (user → org) safe without re-keying Stripe — the
// metadata value never changes once set; only the Postgres row's
// owner_kind / owner_user_id / owner_org_id can shift.
func (c *realClient) CreateCustomer(ctx context.Context, billingAccountID, email string) (*stripego.Customer, error) {
	params := &stripego.CustomerParams{}
	params.Context = ctx
	params.AddMetadata("billing_account_id", billingAccountID)
	// The idempotency key is what makes two first-card requests of one account
	// one Customer. Stripe keeps a key at least 24 hours, repeats a 500 saved
	// under it and refuses it with other parameters, so the key also names the
	// email and the minute: such an answer holds for a minute at most. A second
	// Customer made that way stays unused, because the account keeps the first
	// one written.
	sum := sha256.Sum256([]byte(email))
	params.SetIdempotencyKey(fmt.Sprintf("create-customer-%s-%x-%d", billingAccountID, sum[:8], timeNow().Unix()/60))
	// Stripe requires an email to confirm a setup-mode Checkout Session
	// (and uses it for receipts/dunning). Only set when present so an
	// empty value doesn't get sent.
	if email != "" {
		params.Email = stripego.String(email)
	}
	cust, err := c.sc.Customers.New(params)
	// 409: the create with this key is still running. Stripe says to wait and
	// send the same again (docs.stripe.com/error-low-level); the answer is then
	// that of the first, so this never makes a second Customer.
	for _, wait := range customerConflictWaits {
		var stripeErr *stripego.Error
		if !errors.As(err, &stripeErr) || stripeErr.HTTPStatusCode != http.StatusConflict {
			break
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(wait):
		}
		cust, err = c.sc.Customers.New(params)
	}
	return cust, err
}

// UpdateCustomerEmail backfills the email on an existing Customer (one
// created before email capture). Idempotent — setting the same value is
// a no-op on Stripe's side.
func (c *realClient) UpdateCustomerEmail(ctx context.Context, stripeCustomerID, email string) error {
	params := &stripego.CustomerParams{Email: stripego.String(email)}
	params.Context = ctx
	_, err := c.sc.Customers.Update(stripeCustomerID, params)
	return err
}

// CreateCheckoutSession creates a setup-mode Checkout Session
// (ui_mode=elements) so the user can attach a card via Stripe's
// CheckoutElementsProvider client-side. mode=setup saves the payment
// method for future off-session charges (subscription + metered
// usage) without collecting a payment now — the card-on-file flow.
//
// This replaces the older SetupIntent + Elements integration per
// Stripe's recommended migration to the Checkout Sessions API
// (docs.stripe.com/payments/payment-element/migration-ewcs).
//
// Payment method selection follows the Stripe dashboard (Settings →
// Payment methods) — the Payment Element renders whatever is enabled
// there and adapts per-device (Apple Pay on Safari, Google Pay on
// Chrome, etc.). returnURL is where Stripe redirects after a
// redirect-based confirmation; elements mode requires it even though
// card-only confirmation stays in-page. currency=usd scopes which
// region-specific methods are eligible.
func (c *realClient) CreateCheckoutSession(ctx context.Context, stripeCustomerID, returnURL string) (*stripego.CheckoutSession, error) {
	params := &stripego.CheckoutSessionParams{
		Mode:      stripego.String(string(stripego.CheckoutSessionModeSetup)),
		UIMode:    stripego.String(string(stripego.CheckoutSessionUIModeElements)),
		Customer:  stripego.String(stripeCustomerID),
		Currency:  stripego.String("usd"),
		ReturnURL: stripego.String(returnURL),
	}
	// Expand the underlying SetupIntent so the caller can read
	// session.SetupIntent.ID directly. StartAddPaymentMethod stamps
	// this id onto ms_billing.add_card_requests so setup_intent.succeeded
	// webhook events can correlate back to the originating request.
	params.Expand = []*string{stripego.String("setup_intent")}
	params.Context = ctx
	return c.sc.CheckoutSessions.New(params)
}

// DetachPaymentMethod detaches a payment method from its Customer. The
// mirror row is soft-deleted by the payment_method.detached webhook, not
// here — this call only performs the Stripe-side detach.
func (c *realClient) DetachPaymentMethod(ctx context.Context, stripePaymentMethodID string) error {
	params := &stripego.PaymentMethodDetachParams{}
	params.Context = ctx
	_, err := c.sc.PaymentMethods.Detach(stripePaymentMethodID, params)
	return err
}

// PaymentMethodCardCountry implements Client: the card's issuing country as
// Stripe reports it (payment_method.card.country). It is the payer-jurisdiction
// signal behind the bill read's ESTIMATED tax line (migration 074,
// core-v2#250) until Stripe Tax is wired. A non-card method reports "".
func (c *realClient) PaymentMethodCardCountry(ctx context.Context, stripePaymentMethodID string) (string, error) {
	params := &stripego.PaymentMethodParams{}
	params.Context = ctx
	pm, err := c.sc.PaymentMethods.Get(stripePaymentMethodID, params)
	if err != nil {
		return "", err
	}
	if pm == nil || pm.Card == nil {
		return "", nil
	}
	return pm.Card.Country, nil
}

// RetrieveCharge fetches a charge and projects the card-identifying fields the
// fraud webhook resolves against. payment_method (a plain string id) and
// payment_method_details.card.fingerprint ride the default charge retrieve, so
// no expand params are needed; customer arrives unexpanded (only .ID set),
// which is all we use. Missing card details (a non-card charge) leave the
// respective fields empty rather than erroring — the caller treats an empty
// pm+fingerprint as drift.
func (c *realClient) RetrieveCharge(ctx context.Context, chargeID string) (ChargeCardRef, error) {
	params := &stripego.ChargeParams{}
	params.Context = ctx
	ch, err := c.sc.Charges.Get(chargeID, params)
	if err != nil {
		return ChargeCardRef{}, err
	}
	ref := ChargeCardRef{PaymentMethodID: ch.PaymentMethod}
	if ch.Customer != nil {
		ref.StripeCustomerID = ch.Customer.ID
	}
	if ch.PaymentMethodDetails != nil && ch.PaymentMethodDetails.Card != nil {
		ref.Fingerprint = ch.PaymentMethodDetails.Card.Fingerprint
	}
	return ref, nil
}

// SetDefaultPaymentMethod sets the Customer's invoice-settings default
// payment method. The resulting customer.updated webhook syncs the
// mirror's is_default flags for the account.
func (c *realClient) SetDefaultPaymentMethod(ctx context.Context, stripeCustomerID, stripePaymentMethodID string) error {
	params := &stripego.CustomerParams{
		InvoiceSettings: &stripego.CustomerInvoiceSettingsParams{
			DefaultPaymentMethod: stripego.String(stripePaymentMethodID),
		},
	}
	params.Context = ctx
	_, err := c.sc.Customers.Update(stripeCustomerID, params)
	return err
}

// GetCustomer retrieves a Customer for the pay-time invoice-settings default
// payment-method gate.
func (c *realClient) GetCustomer(ctx context.Context, stripeCustomerID string) (*stripego.Customer, error) {
	params := &stripego.CustomerParams{}
	params.Context = ctx
	return c.sc.Customers.Get(stripeCustomerID, params)
}

// CreateDraftInvoice creates an EMPTY draft invoice line items are then
// pinned to (CreateInvoiceItem) and that charges only on FinalizeInvoice.
// PendingInvoiceItemsBehavior=exclude is load-bearing (review 2026-07-06, C2):
// it guarantees this invoice can never sweep up another charge leg's orphaned
// customer-level pending item — with several independent item→invoice
// sequences per account, the legacy include behavior pooled a crashed leg's
// item onto the next leg's unrelated invoice. ref is stamped as the
// ms_charge_ref metadata anchor for crash reconciliation. The deterministic
// Idempotency-Key (inv-<id>) makes a re-run reuse the original draft.
func (c *realClient) CreateDraftInvoice(ctx context.Context, custID, ref, idemKey string) (Invoice, error) {
	params := inertDraftInvoiceParams(custID)
	if ref != "" {
		params.AddMetadata("ms_charge_ref", ref)
	}
	return c.createInvoice(ctx, params, idemKey)
}

func (c *realClient) CreateCreditPurchaseInvoice(
	ctx context.Context,
	customerID string,
	accountID string,
	ledgerID string,
	idemKey string,
) (Invoice, error) {
	params := inertDraftInvoiceParams(customerID)
	params.AddMetadata("ms_charge_ref", "credit-purchase:"+ledgerID)
	params.AddMetadata("ms_credit_operation", "purchase")
	params.AddMetadata("ms_credit_account_id", accountID)
	params.AddMetadata("ms_credit_ledger_id", ledgerID)
	return c.createInvoice(ctx, params, idemKey)
}

func inertDraftInvoiceParams(customerID string) *stripego.InvoiceParams {
	return &stripego.InvoiceParams{
		Customer:                    stripego.String(customerID),
		CollectionMethod:            stripego.String(string(stripego.InvoiceCollectionMethodChargeAutomatically)),
		AutoAdvance:                 stripego.Bool(false),
		PendingInvoiceItemsBehavior: stripego.String("exclude"),
	}
}

func (c *realClient) createInvoice(
	ctx context.Context,
	params *stripego.InvoiceParams,
	idemKey string,
) (Invoice, error) {
	params.Context = ctx
	params.SetIdempotencyKey(idemKey)
	inv, err := c.sc.Invoices.New(params)
	if err != nil {
		return Invoice{}, err
	}
	return projectInvoice(inv), nil
}

// CreateAutoTopUpInvoice creates the one-shot selected-card invoice. It stays
// inert through finalization because auto_advance=false; the executor later
// calls PayInvoiceWithMethod explicitly with this same frozen payment method.
// Setting DefaultPaymentMethod on the invoice is defense in depth and also
// makes Stripe's hosted audit trail identify the intended card.
func (c *realClient) CreateAutoTopUpInvoice(
	ctx context.Context,
	customerID string,
	paymentMethodID string,
	accountID string,
	ledgerID string,
	idemKey string,
) (Invoice, error) {
	params := &stripego.InvoiceParams{
		Customer:                    stripego.String(customerID),
		DefaultPaymentMethod:        stripego.String(paymentMethodID),
		CollectionMethod:            stripego.String(string(stripego.InvoiceCollectionMethodChargeAutomatically)),
		AutoAdvance:                 stripego.Bool(false),
		PendingInvoiceItemsBehavior: stripego.String("exclude"),
	}
	params.AddMetadata("ms_charge_ref", "credit-auto-topup:"+ledgerID)
	params.AddMetadata("ms_credit_operation", "auto_topup")
	params.AddMetadata("ms_credit_account_id", accountID)
	params.AddMetadata("ms_credit_ledger_id", ledgerID)
	return c.createInvoice(ctx, params, idemKey)
}

// CreateInvoiceItem creates an invoice item PINNED to the given draft invoice
// (never a floating customer-level pending item — see CreateDraftInvoice).
// amountCents is whole cents (the caller converts micro-dollars → cents
// round-half-up before this call; Stripe amounts are integer minor units). The
// period is the half-open [Start, End) coverage window; its zero value omits
// Stripe's native invoice-item period. A deterministic Idempotency-Key makes a
// re-run safe: Stripe returns the original item (already pinned to the same
// replayed draft) instead of creating a second one. We project to a plain
// InvoiceItem (id only) so consumers stay off stripe-go.
func (c *realClient) CreateInvoiceItem(ctx context.Context, custID, invoiceID string, amountCents int64, currency, desc string, period LinePeriod, idemKey string) (InvoiceItem, error) {
	return c.createInvoiceItem(ctx, custID, invoiceID, amountCents, currency, desc, period, idemKey, CombinedProrationItemIdentity{})
}

const (
	combinedProrationComponentMetadata = "ms_combined_proration_component"
	combinedProrationAppMetadata       = "ms_combined_proration_app_id"
	combinedProrationTimerMetadata     = "ms_combined_proration_timer_id"
)

// CreateCombinedProrationInvoiceItem is the metadata-authenticated variant
// used by combined app-creation recovery. The metadata survives Stripe's
// finite idempotency-key retention and lets a later retry correlate every
// listed resource to the exact database-frozen base/timer identity.
func (c *realClient) CreateCombinedProrationInvoiceItem(
	ctx context.Context,
	custID string,
	invoiceID string,
	amountCents int64,
	currency string,
	desc string,
	period LinePeriod,
	idemKey string,
	identity CombinedProrationItemIdentity,
) (InvoiceItem, error) {
	if identity.AppID == "" {
		return InvoiceItem{}, errors.New("combined proration app id required")
	}
	return c.createInvoiceItem(ctx, custID, invoiceID, amountCents, currency, desc, period, idemKey, identity)
}

func (c *realClient) createInvoiceItem(
	ctx context.Context,
	custID string,
	invoiceID string,
	amountCents int64,
	currency string,
	desc string,
	period LinePeriod,
	idemKey string,
	identity CombinedProrationItemIdentity,
) (InvoiceItem, error) {
	params := &stripego.InvoiceItemParams{
		Customer: stripego.String(custID),
		Invoice:  stripego.String(invoiceID),
		Amount:   stripego.Int64(amountCents),
		Currency: stripego.String(currency),
	}
	if desc != "" {
		params.Description = stripego.String(desc)
	}
	if identity.AppID != "" {
		component := CombinedProrationComponentAppBase
		if identity.TimerID != "" {
			component = CombinedProrationComponentModuleOverage
			params.AddMetadata(combinedProrationTimerMetadata, identity.TimerID)
		}
		params.AddMetadata(combinedProrationComponentMetadata, component)
		params.AddMetadata(combinedProrationAppMetadata, identity.AppID)
	}
	params.Period = itemPeriodParams(period)
	params.Context = ctx
	params.SetIdempotencyKey(idemKey)
	item, err := c.sc.InvoiceItems.New(params)
	if err != nil {
		return InvoiceItem{}, err
	}
	return projectInvoiceItem(item), nil
}

// ListInvoiceItems returns every invoice item attached to one invoice. The
// executor uses the complete paginated list as its durable resource-truth
// check, rather than trusting an idempotency key Stripe may have pruned.
func (c *realClient) ListInvoiceItems(ctx context.Context, invoiceID string) ([]InvoiceItem, error) {
	params := &stripego.InvoiceItemListParams{
		Invoice: stripego.String(invoiceID),
	}
	params.Context = ctx
	params.Limit = stripego.Int64(100)
	iter := c.sc.InvoiceItems.List(params)
	items := make([]InvoiceItem, 0)
	for iter.Next() {
		items = append(items, projectInvoiceItem(iter.InvoiceItem()))
	}
	if err := iter.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

func projectInvoiceItem(item *stripego.InvoiceItem) InvoiceItem {
	if item == nil {
		return InvoiceItem{}
	}
	return InvoiceItem{
		ID:                         item.ID,
		AmountCents:                item.Amount,
		Currency:                   string(item.Currency),
		Description:                item.Description,
		Period:                     projectLinePeriod(item.Period),
		CombinedProrationComponent: item.Metadata[combinedProrationComponentMetadata],
		CombinedProrationAppID:     item.Metadata[combinedProrationAppMetadata],
		CombinedProrationTimerID:   item.Metadata[combinedProrationTimerMetadata],
	}
}

func projectLinePeriod(period *stripego.Period) LinePeriod {
	if period == nil {
		return LinePeriod{}
	}
	return LinePeriod{
		Start: time.Unix(period.Start, 0).UTC(),
		End:   time.Unix(period.End, 0).UTC(),
	}
}

// ListInvoicePayments returns every paid allocation attached to one invoice,
// expanding the underlying PaymentIntent payer facts. Auto-top-up settlement
// rejects anything except one exact default allocation funded by the frozen
// customer/card.
func (c *realClient) ListInvoicePayments(ctx context.Context, invoiceID string) ([]InvoicePaymentProof, error) {
	params := &stripego.InvoicePaymentListParams{
		Invoice: stripego.String(invoiceID),
		Status:  stripego.String("paid"),
	}
	params.Context = ctx
	params.Limit = stripego.Int64(100)
	params.AddExpand("data.payment.payment_intent.customer")
	params.AddExpand("data.payment.payment_intent.payment_method")
	iter := c.sc.InvoicePayments.List(params)
	payments := make([]InvoicePaymentProof, 0)
	for iter.Next() {
		payments = append(payments, projectInvoicePayment(iter.InvoicePayment()))
	}
	if err := iter.Err(); err != nil {
		return nil, err
	}
	return payments, nil
}

func projectInvoicePayment(payment *stripego.InvoicePayment) InvoicePaymentProof {
	if payment == nil {
		return InvoicePaymentProof{}
	}
	out := InvoicePaymentProof{
		ID:              payment.ID,
		Status:          payment.Status,
		IsDefault:       payment.IsDefault,
		AmountPaid:      payment.AmountPaid,
		AmountRequested: payment.AmountRequested,
		Currency:        string(payment.Currency),
	}
	if payment.Invoice != nil {
		out.InvoiceID = payment.Invoice.ID
	}
	if payment.Payment == nil {
		return out
	}
	out.PaymentType = string(payment.Payment.Type)
	intent := payment.Payment.PaymentIntent
	if intent == nil {
		return out
	}
	out.PaymentIntentID = intent.ID
	out.PaymentIntentStatus = string(intent.Status)
	out.PaymentIntentAmount = intent.Amount
	out.AmountReceived = intent.AmountReceived
	out.PaymentIntentCurrency = string(intent.Currency)
	if intent.Customer != nil {
		out.PaymentIntentCustomer = intent.Customer.ID
	}
	if intent.PaymentMethod != nil {
		out.PaymentMethodID = intent.PaymentMethod.ID
	}
	return out
}

// itemPeriodParams maps a LinePeriod to Stripe params; nil when either bound is unset.
func itemPeriodParams(p LinePeriod) *stripego.InvoiceItemPeriodParams {
	if p.Start.IsZero() || p.End.IsZero() {
		return nil
	}
	return &stripego.InvoiceItemPeriodParams{
		Start: stripego.Int64(p.Start.UTC().Unix()),
		End:   stripego.Int64(p.End.UTC().Unix()),
	}
}

// FinalizeInvoice finalizes the draft with auto_advance=true — Stripe runs the
// off-session PaymentIntent against the default PM (the metered auto-charge).
// The ONLY money-moving step of the draft→items→finalize flow. The
// deterministic Idempotency-Key (fin-<id>) makes a re-run replay the original
// finalization instead of double-charging. Projected to a plain Invoice
// (id/status/amounts) for the mirror.
func (c *realClient) FinalizeInvoice(ctx context.Context, invoiceID, idemKey string) (Invoice, error) {
	params := &stripego.InvoiceFinalizeInvoiceParams{
		AutoAdvance: stripego.Bool(true),
	}
	params.AddExpand("confirmation_secret")
	params.Context = ctx
	params.SetIdempotencyKey(idemKey)
	inv, err := c.sc.Invoices.FinalizeInvoice(invoiceID, params)
	if err != nil {
		return Invoice{}, err
	}
	return projectInvoice(inv), nil
}

// FinalizeInvoiceWithoutAutoAdvance opens an auto-top-up invoice but leaves
// automatic collection, retries, reminders, and state advancement disabled.
// The only authorized charge is the following explicit, idempotent pay call.
func (c *realClient) FinalizeInvoiceWithoutAutoAdvance(ctx context.Context, invoiceID, idemKey string) (Invoice, error) {
	params := &stripego.InvoiceFinalizeInvoiceParams{
		AutoAdvance: stripego.Bool(false),
	}
	params.AddExpand("confirmation_secret")
	params.Context = ctx
	params.SetIdempotencyKey(idemKey)
	inv, err := c.sc.Invoices.FinalizeInvoice(invoiceID, params)
	if err != nil {
		return Invoice{}, err
	}
	return projectInvoice(inv), nil
}

// GetInvoice retrieves an invoice and projects it. confirmation_secret must be
// expanded for Stripe to return its PaymentIntent client_secret. Customer stays
// unexpanded as an id-only *Customer — all the pre-pay gate/charge coherence
// check needs (see the interface comment).
func (c *realClient) GetInvoice(ctx context.Context, stripeInvoiceID string) (Invoice, error) {
	params := &stripego.InvoiceParams{}
	params.AddExpand("confirmation_secret")
	params.Context = ctx
	inv, err := c.sc.Invoices.Get(stripeInvoiceID, params)
	if err != nil {
		return Invoice{}, err
	}
	return projectInvoice(inv), nil
}

// PayInvoice pays a finalized invoice with the Customer's default payment
// method (Stripe's default when no payment_method param is sent). NO
// Idempotency-Key — deliberately, unlike the other money calls here: Stripe
// replays the saved response on an identical key for ~24h, declines included,
// so a deterministic key would replay the original decline after the user
// fixed their card (the exact retry this RPC exists for). Double-charge
// protection is resource-level: Stripe errors invoice_already_paid on a paid
// invoice (see the interface comment). Projected to a plain Invoice so the
// caller can settle the mirror from the returned post-pay snapshot; the
// invoice webhook's later re-apply is idempotent.
func (c *realClient) PayInvoice(ctx context.Context, stripeInvoiceID string) (Invoice, error) {
	params := &stripego.InvoicePayParams{}
	params.Context = ctx
	inv, err := c.sc.Invoices.Pay(stripeInvoiceID, params)
	if err != nil {
		return Invoice{}, err
	}
	return projectInvoice(inv), nil
}

// PayInvoiceWithMethod performs the auto-top-up's sole money-moving request.
// The selected card is repeated explicitly (rather than relying on a mutable
// Customer default), off_session is pinned true, and the deterministic key
// makes concurrent triggers/retries converge on one Stripe payment attempt.
func (c *realClient) PayInvoiceWithMethod(ctx context.Context, invoiceID, paymentMethodID, idemKey string) (Invoice, error) {
	params := &stripego.InvoicePayParams{
		PaymentMethod: stripego.String(paymentMethodID),
		OffSession:    stripego.Bool(true),
	}
	params.Context = ctx
	params.SetIdempotencyKey(idemKey)
	inv, err := c.sc.Invoices.Pay(invoiceID, params)
	if err != nil {
		return Invoice{}, err
	}
	return projectInvoice(inv), nil
}

// VoidInvoice closes a verified-unpaid auto-top-up invoice under a
// deterministic key. The executor does not mark the ledger failed unless this
// call succeeds (or the invoice already reads void), so network ambiguity never
// trades a recoverable pending attempt for an uncoordinated later charge.
func (c *realClient) VoidInvoice(ctx context.Context, invoiceID, idemKey string) (Invoice, error) {
	params := &stripego.InvoiceVoidInvoiceParams{}
	params.Context = ctx
	params.SetIdempotencyKey(idemKey)
	inv, err := c.sc.Invoices.VoidInvoice(invoiceID, params)
	if err != nil {
		return Invoice{}, err
	}
	return projectInvoice(inv), nil
}

// DeleteDraftInvoice permanently removes a one-off draft. Stripe does not
// accept meaningful parameters for this DELETE; resource-level verification is
// performed by the executor with an independent GetInvoice afterward.
func (c *realClient) DeleteDraftInvoice(ctx context.Context, invoiceID string) (Invoice, error) {
	params := &stripego.InvoiceParams{}
	params.Context = ctx
	inv, err := c.sc.Invoices.Del(invoiceID, params)
	if err != nil {
		return Invoice{}, err
	}
	return projectInvoice(inv), nil
}

// FindInvoiceByRef searches the Customer's invoices for the ms_charge_ref
// metadata anchor — the crash-recovery read for retries past Stripe's ~24h
// idempotency-key window (see the interface comment). Uses the Stripe Search
// API; at most one invoice can carry a given ref (the ref is the deterministic
// charge identity and the draft that carries it is created under an idem key).
func (c *realClient) FindInvoiceByRef(ctx context.Context, custID, ref string) (Invoice, bool, error) {
	params := &stripego.InvoiceSearchParams{
		SearchParams: stripego.SearchParams{
			Query:   fmt.Sprintf(`customer:"%s" AND metadata["ms_charge_ref"]:"%s"`, custID, ref),
			Limit:   stripego.Int64(1),
			Context: ctx,
		},
	}
	it := c.sc.Invoices.Search(params)
	if it.Next() {
		return projectInvoice(it.Invoice()), true, nil
	}
	if err := it.Err(); err != nil {
		return Invoice{}, false, err
	}
	return Invoice{}, false, nil
}

// projectInvoice maps a stripe-go invoice to the trust-boundary-edge Invoice
// projection the cycle consumer mirrors. Customer arrives unexpanded (only
// .ID set), which is all CustomerID carries.
func projectInvoice(inv *stripego.Invoice) Invoice {
	out := Invoice{
		ID:                  inv.ID,
		Status:              string(inv.Status),
		CollectionMethod:    string(inv.CollectionMethod),
		AutoAdvance:         inv.AutoAdvance,
		Deleted:             inv.Deleted,
		AmountDue:           inv.AmountDue,
		AmountPaid:          inv.AmountPaid,
		AmountRemaining:     inv.AmountRemaining,
		AmountPaidOffStripe: inv.AmountPaidOffStripe,
		Total:               inv.Total,
		Currency:            string(inv.Currency),
		Number:              inv.Number,
		HostedInvoiceURL:    inv.HostedInvoiceURL,
		InvoicePDF:          inv.InvoicePDF,
	}
	if inv.Customer != nil {
		out.CustomerID = inv.Customer.ID
	}
	if inv.DefaultPaymentMethod != nil {
		out.DefaultPaymentMethodID = inv.DefaultPaymentMethod.ID
	}
	if inv.Metadata != nil {
		out.ChargeRef = inv.Metadata["ms_charge_ref"]
		out.CreditOperation = inv.Metadata["ms_credit_operation"]
		out.CreditAccountID = inv.Metadata["ms_credit_account_id"]
		out.CreditLedgerID = inv.Metadata["ms_credit_ledger_id"]
	}
	if inv.ConfirmationSecret != nil {
		out.ClientSecret = inv.ConfirmationSecret.ClientSecret
	}
	return out
}

// NewVerifier returns a Verifier for the configured webhook signing
// secret. webhookSecret is distinct from the main Stripe secret key
// and is rotated independently (Stripe Dashboard → Developers →
// Webhooks → signing secret).
//
// An EMPTY secret returns a fail-closed Verifier that rejects every
// event. This branch is load-bearing, not a convenience: an empty-key
// realVerifier would be fail-OPEN — ConstructEvent HMACs with "" and an
// attacker who guesses the secret is unset can sign payloads that PASS.
// It also lets the webhook binaries boot on a deployment whose secret
// slot is not yet filled (EventBridge is the trusted delivery path;
// ProcessTrusted never calls the verifier), instead of crash-looping at
// init and feeding the canary error alarm.
func NewVerifier(webhookSecret string) Verifier {
	if webhookSecret == "" {
		return rejectAllVerifier{}
	}
	return &realVerifier{secret: webhookSecret}
}

// rejectAllVerifier is the no-secret posture: every signed-delivery
// verification fails. Trusted (EventBridge) processing never reaches it.
type rejectAllVerifier struct{}

func (rejectAllVerifier) Verify([]byte, string) (stripego.Event, error) {
	return stripego.Event{}, errors.New("stripe webhook signing secret not configured — signed deliveries are rejected (fail closed)")
}

type realVerifier struct {
	secret string
}

// Verify wraps stripe-go's webhook.ConstructEvent. The package
// enforces the default 5-minute replay window; events older than
// that are rejected even if the signature is valid (defense against
// captured-payload replay attacks).
func (v *realVerifier) Verify(payload []byte, signature string) (stripego.Event, error) {
	return stripewebhook.ConstructEvent(payload, signature, v.secret)
}

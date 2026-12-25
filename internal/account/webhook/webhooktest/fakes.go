// Package webhooktest provides fakes for unit-testing code that
// depends on the billingstripe.Verifier and webhook.Store interfaces.
//
// FakeStore is configurable: zero values give a "successful no-op"
// store useful for happy-path tests; tests that need to assert calls
// (router_test.go) read the recorded slices/maps; tests that need to
// simulate failures (drift, DB down) set the Err* fields.
package webhooktest

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"time"

	stripego "github.com/stripe/stripe-go/v85"

	"github.com/mirrorstack-ai/billing-engine/internal/account/webhook"
	billingstripe "github.com/mirrorstack-ai/billing-engine/internal/shared/stripe"
)

// FakeVerifier implements billingstripe.Verifier. Configure Event for
// the happy path or Err to simulate a verification failure.
type FakeVerifier struct {
	Event stripego.Event
	Err   error
}

// Verify returns the configured Event and Err pair.
func (f *FakeVerifier) Verify(_ []byte, _ string) (stripego.Event, error) {
	return f.Event, f.Err
}

// FakeStore implements webhook.Store. The recording fields (Processed,
// DefaultsSet, Inserts, SoftDeletes) capture every call so tests can
// assert post-conditions; the boolean fields (TouchedFound, InsertFound,
// InsertBecameDefault, SoftDelFound) drive method return values; the
// Err* fields force a particular error path on demand.
//
// Use NewFakeStore() for sensible defaults — every "found" boolean
// true, the Processed map initialized, no errors.
type FakeStore struct {
	// Recording
	Processed          map[string]bool                     // event IDs that have a mark (in work or done)
	InWorkSince        map[string]time.Time                // the marked events whose work is not finished
	Now                func() time.Time                    // the store's clock; nil = time.Now
	DefaultsSet        []string                            // "customerID=defaultPM" pairs from SetDefaultPaymentMethod
	Inserts            []webhook.InsertPaymentMethodParams // params from InsertPaymentMethod
	SoftDeletes        []string                            // stripe_payment_method_id values from SoftDeletePaymentMethod
	StampedPMs         []string                            // "setupIntentID=stripePMID" from SetAddCardRequestStripePM
	DemeritFailed      []string                            // stripe_invoice_id values from ApplyDemeritOnFailure
	DemeritSettled     []string                            // stripe_invoice_id values from ApplyDemeritOnSettle
	ResolvedPMs        []string                            // stripe_payment_method_id values from ResolvePendingAddCardRequest
	FailedSetupIntents []string                            // "setupIntentID=failureCode" from FailAddCardRequestBySetupIntent
	ActivatedCustomers []string                            // stripe_customer_id values from StampAccountActivated

	AppliedInvoices  []webhook.ApplyInvoiceStatusParams // captured calls to ApplyInvoiceStatus
	RelaxedInvoices  []string                           // stripe_invoice_id values from RelaxCollectionOnPaidInvoice
	FailedInvoices   []string                           // stripe_invoice_id values from MarkInvoiceFailed
	FraudFlags       []FraudFlag                        // captured calls to FlagPaymentMethodFraud
	insertedDefaults map[string]bool                    // advisory is_default by stripe_payment_method_id

	// Found-flag knobs
	FailSetupNotFound   bool // FailAddCardRequestBySetupIntent returns found=false (nothing pending)
	TouchedFound        bool // returned by TouchAccountByStripeCustomer
	InsertFound         bool // returned by InsertPaymentMethod
	InsertBecameDefault bool // returned by InsertPaymentMethod
	InsertRetired       bool // returned by InsertPaymentMethod
	SoftDelFound        bool // returned by SoftDeletePaymentMethod
	InvoiceFound        bool // returned by ApplyInvoiceStatus
	Relaxed             bool // returned by RelaxCollectionOnPaidInvoice
	FraudFound          bool // returned by FlagPaymentMethodFraud
	ActivatedNew        bool // returned by StampAccountActivated (firstBind)

	// Error injection
	ErrMark         error // from MarkEventInWork
	ErrDone         error // from MarkEventDone
	ErrUnmark       error // from UnmarkEventProcessed
	ErrTouch        error // from TouchAccountByStripeCustomer
	ErrSetDefault   error // from SetDefaultPaymentMethod
	ErrInsert       error // from InsertPaymentMethod
	ErrSoftDel      error // from SoftDeletePaymentMethod
	ErrStamp        error // from SetAddCardRequestStripePM
	ErrResolve      error // from ResolvePendingAddCardRequest
	ErrFailSetup    error // from FailAddCardRequestBySetupIntent
	ErrApplyInvoice error // from ApplyInvoiceStatus
	ErrRelax        error // from RelaxCollectionOnPaidInvoice
	ErrMarkFailed   error // from MarkInvoiceFailed
	ErrFlagFraud    error // from FlagPaymentMethodFraud
	ErrActivate     error // from StampAccountActivated
}

// FraudFlag records one FlagPaymentMethodFraud call.
type FraudFlag struct {
	StripeCustomerID      string
	Fingerprint           string
	StripePaymentMethodID string
	Reason                string
}

// NewFakeStore returns a FakeStore configured for happy-path tests:
// every "found" boolean true, the Processed map initialized, no
// errors injected.
func NewFakeStore() *FakeStore {
	return &FakeStore{
		Processed:    map[string]bool{},
		TouchedFound: true,
		InsertFound:  true,
		SoftDelFound: true,
		InvoiceFound: true,
		FraudFound:   true,
		ActivatedNew: true,
	}
}

// MarkEventInWork keeps the rules of the SQL statement of the same name.
func (s *FakeStore) MarkEventInWork(_ context.Context, eventID, _ string) (webhook.EventState, error) {
	if s.ErrMark != nil {
		return 0, s.ErrMark
	}
	now := time.Now
	if s.Now != nil {
		now = s.Now
	}
	if s.Processed[eventID] {
		since, inWork := s.InWorkSince[eventID]
		if !inWork {
			return webhook.EventDone, nil
		}
		if now().Sub(since) <= webhook.EventTakeoverAfter {
			return webhook.EventInWork, nil
		}
	}
	if s.InWorkSince == nil {
		s.InWorkSince = map[string]time.Time{}
	}
	s.Processed[eventID] = true
	s.InWorkSince[eventID] = now()
	return webhook.EventClaimed, nil
}

func (s *FakeStore) MarkEventDone(_ context.Context, eventID string) error {
	if s.ErrDone != nil {
		return s.ErrDone
	}
	delete(s.InWorkSince, eventID)
	return nil
}

func (s *FakeStore) UnmarkEventProcessed(_ context.Context, eventID string) error {
	if s.ErrUnmark != nil {
		return s.ErrUnmark
	}
	delete(s.Processed, eventID)
	delete(s.InWorkSince, eventID)
	return nil
}

func (s *FakeStore) TouchAccountByStripeCustomer(_ context.Context, _ string) (bool, error) {
	if s.ErrTouch != nil {
		return false, s.ErrTouch
	}
	return s.TouchedFound, nil
}

func (s *FakeStore) SetDefaultPaymentMethod(_ context.Context, customerID, defaultPM string) error {
	if s.ErrSetDefault != nil {
		return s.ErrSetDefault
	}
	s.DefaultsSet = append(s.DefaultsSet, customerID+"="+defaultPM)
	return nil
}

func (s *FakeStore) InsertPaymentMethod(_ context.Context, _ string, params webhook.InsertPaymentMethodParams) (bool, bool, bool, error) {
	if s.ErrInsert != nil {
		return false, false, false, s.ErrInsert
	}
	s.Inserts = append(s.Inserts, params)
	if s.InsertRetired {
		return s.InsertFound, false, true, nil
	}
	if s.insertedDefaults == nil {
		s.insertedDefaults = map[string]bool{}
	}
	if isDefault, ok := s.insertedDefaults[params.StripePaymentMethodID]; ok {
		return s.InsertFound, isDefault, false, nil
	}
	s.insertedDefaults[params.StripePaymentMethodID] = s.InsertBecameDefault
	return s.InsertFound, s.InsertBecameDefault, false, nil
}

func (s *FakeStore) StampAccountActivated(_ context.Context, customerID string) (bool, error) {
	if s.ErrActivate != nil {
		return false, s.ErrActivate
	}
	s.ActivatedCustomers = append(s.ActivatedCustomers, customerID)
	return s.ActivatedNew, nil
}

func (s *FakeStore) SoftDeletePaymentMethod(_ context.Context, stripePMID string) (bool, error) {
	if s.ErrSoftDel != nil {
		return false, s.ErrSoftDel
	}
	s.SoftDeletes = append(s.SoftDeletes, stripePMID)
	return s.SoftDelFound, nil
}

func (s *FakeStore) SetAddCardRequestStripePM(_ context.Context, setupIntentID, stripePMID string) error {
	if s.ErrStamp != nil {
		return s.ErrStamp
	}
	s.StampedPMs = append(s.StampedPMs, setupIntentID+"="+stripePMID)
	return nil
}

func (s *FakeStore) FailAddCardRequestBySetupIntent(_ context.Context, setupIntentID, failureCode string) (bool, error) {
	if s.ErrFailSetup != nil {
		return false, s.ErrFailSetup
	}
	s.FailedSetupIntents = append(s.FailedSetupIntents, setupIntentID+"="+failureCode)
	return !s.FailSetupNotFound, nil
}

func (s *FakeStore) ResolvePendingAddCardRequest(_ context.Context, stripePMID string) error {
	if s.ErrResolve != nil {
		return s.ErrResolve
	}
	s.ResolvedPMs = append(s.ResolvedPMs, stripePMID)
	return nil
}

func (s *FakeStore) ApplyInvoiceStatus(_ context.Context, params webhook.ApplyInvoiceStatusParams) (bool, error) {
	if s.ErrApplyInvoice != nil {
		return false, s.ErrApplyInvoice
	}
	s.AppliedInvoices = append(s.AppliedInvoices, params)
	return s.InvoiceFound, nil
}

func (s *FakeStore) RelaxCollectionOnPaidInvoice(_ context.Context, stripeInvoiceID string) (bool, error) {
	if s.ErrRelax != nil {
		return false, s.ErrRelax
	}
	s.RelaxedInvoices = append(s.RelaxedInvoices, stripeInvoiceID)
	return s.Relaxed, nil
}

// ApplyDemeritOnFailure / ApplyDemeritOnSettle record the demerit transitions
// the router asked for; the fake never scores, it remembers.
func (s *FakeStore) ApplyDemeritOnFailure(_ context.Context, stripeInvoiceID string) (bool, error) {
	s.DemeritFailed = append(s.DemeritFailed, stripeInvoiceID)
	return true, nil
}

func (s *FakeStore) ApplyDemeritOnSettle(_ context.Context, stripeInvoiceID string) (bool, error) {
	s.DemeritSettled = append(s.DemeritSettled, stripeInvoiceID)
	return true, nil
}

func (s *FakeStore) MarkInvoiceFailed(_ context.Context, stripeInvoiceID string) error {
	if s.ErrMarkFailed != nil {
		return s.ErrMarkFailed
	}
	s.FailedInvoices = append(s.FailedInvoices, stripeInvoiceID)
	return nil
}

func (s *FakeStore) FlagPaymentMethodFraud(_ context.Context, stripeCustomerID, fingerprint, stripePaymentMethodID, reason string) (bool, error) {
	if s.ErrFlagFraud != nil {
		return false, s.ErrFlagFraud
	}
	s.FraudFlags = append(s.FraudFlags, FraudFlag{
		StripeCustomerID:      stripeCustomerID,
		Fingerprint:           fingerprint,
		StripePaymentMethodID: stripePaymentMethodID,
		Reason:                reason,
	})
	return s.FraudFound, nil
}

// FakeChargeRetriever implements webhook.ChargeRetriever and
// webhook.DefaultPMSetter. Refs maps a charge id to the card ref it resolves
// to; Err forces a retrieve failure. A charge id absent from Refs resolves to
// the zero ChargeCardRef (empty pm+fingerprint — the non-card / drift path).
// CustomerDefaults maps a customer id to its default card at Stripe.
type FakeChargeRetriever struct {
	Refs          map[string]billingstripe.ChargeCardRef
	Err           error
	DefaultsSet   []string
	ErrSetDefault error

	CustomerDefaults map[string]string
	ErrGetCustomer   error
}

func (f *FakeChargeRetriever) RetrieveCharge(_ context.Context, chargeID string) (billingstripe.ChargeCardRef, error) {
	if f.Err != nil {
		return billingstripe.ChargeCardRef{}, f.Err
	}
	return f.Refs[chargeID], nil
}

// GetCustomer answers as Stripe does for a Customer read, where the default card
// is a plain id (docs.stripe.com/api/customers/object).
func (f *FakeChargeRetriever) GetCustomer(_ context.Context, customerID string) (*stripego.Customer, error) {
	if f.ErrGetCustomer != nil {
		return nil, f.ErrGetCustomer
	}
	var defaultPM any
	if id := f.CustomerDefaults[customerID]; id != "" {
		defaultPM = id
	}
	raw, err := json.Marshal(map[string]any{
		"id": customerID, "object": "customer",
		"invoice_settings": map[string]any{"default_payment_method": defaultPM},
	})
	if err != nil {
		return nil, err
	}
	customer := &stripego.Customer{}
	return customer, json.Unmarshal(raw, customer)
}

func (f *FakeChargeRetriever) SetDefaultPaymentMethod(_ context.Context, customerID, paymentMethodID string) error {
	f.DefaultsSet = append(f.DefaultsSet, customerID+"="+paymentMethodID)
	return f.ErrSetDefault
}

// SilentLogger returns a slog.Logger that discards all output. Useful
// for tests that don't make logging assertions.
func SilentLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

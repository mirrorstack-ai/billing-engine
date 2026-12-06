package billing_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/mirrorstack-ai/billing-engine/internal/account/billing"
	"github.com/mirrorstack-ai/billing-engine/internal/account/creditpurchase"
	"github.com/mirrorstack-ai/billing-engine/internal/account/creditrecovery"
)

// unarmedCreditPurchaseSvc is the service every shipped binary built before
// core-v2#2086 BILL-2: an executor with no intent proposer.
func unarmedCreditPurchaseSvc(store *fakeStore, stripe *fakeStripe) *billing.Service {
	executor := creditpurchase.NewExecutor(
		&fakeCreditPurchaseStore{store: store},
		&fakeCreditPurchaseSettler{store: store},
		stripe,
	)
	return billing.NewService(store, stripe, "").
		WithCreditPurchaseExecutor(creditrecovery.GuardManualPurchaseExecutor(
			creditrecovery.NewRuntimeCapability(func(context.Context) (bool, error) { return true, nil }),
			executor,
		)).
		WithCreditRecoveryCapability(creditrecovery.NewRuntimeCapability(
			func(context.Context) (bool, error) { return true, nil },
		)).
		WithCreditWallet(true)
}

// 🔴 BILL-2: an unarmed deployment answered every purchase with INTERNAL and
// left a pending, armed ledger row behind each one. It must refuse by name
// and write nothing.
func TestStartCreditPurchase_UnarmedRefusesBeforeWritingARow(t *testing.T) {
	store := newFakeStore()
	userID, accountID := uuid.New(), uuid.New()
	store.accountsByUser[userID] = fakeAccount{id: accountID}
	store.stripeCustomerOf[accountID] = "cus_credit"
	stripeFake := &fakeStripe{}
	svc := unarmedCreditPurchaseSvc(store, stripeFake)

	_, err := svc.StartCreditPurchase(context.Background(), billing.StartCreditPurchaseRequest{
		OwnerUserID:    userID,
		AmountMicros:   12_340_000,
		IdempotencyKey: "credit-purchase-unarmed",
	})

	requireBillingErrorCode(t, err, billing.CodeUnavailable)
	require.Equal(t, 0, store.creditPurchaseCreates, "a refused purchase wrote a ledger row")
	require.Empty(t, stripeFake.creditDraftCalls)
	require.Empty(t, stripeFake.creditFinalizeCalls)
}

// A row written before the refusal existed is replayed by its idempotency key;
// that replay must answer the same clean refusal, not INTERNAL.
func TestStartCreditPurchase_UnarmedReplayOfAStuckRowIsNotInternal(t *testing.T) {
	store := newFakeStore()
	userID, accountID := uuid.New(), uuid.New()
	store.accountsByUser[userID] = fakeAccount{id: accountID}
	store.stripeCustomerOf[accountID] = "cus_credit"
	stripeFake := &fakeStripe{}
	svc := unarmedCreditPurchaseSvc(store, stripeFake)
	const key = "credit-purchase-stuck"
	_, err := store.CreatePendingCreditPurchase(context.Background(), accountID, 12_340_000, key)
	require.NoError(t, err)

	_, err = svc.StartCreditPurchase(context.Background(), billing.StartCreditPurchaseRequest{
		OwnerUserID:    userID,
		AmountMicros:   12_340_000,
		IdempotencyKey: key,
	})

	requireBillingErrorCode(t, err, billing.CodeUnavailable)
	require.Equal(t, 1, store.creditPurchaseCreates, "the replay wrote a second row")
	require.Empty(t, stripeFake.creditDraftCalls)
}

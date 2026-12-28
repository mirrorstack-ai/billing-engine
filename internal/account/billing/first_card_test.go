package billing_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	stripego "github.com/stripe/stripe-go/v85"

	"github.com/mirrorstack-ai/billing-engine/internal/account/billing"
)

// forgetfulStripe makes a new Customer on every call, as Stripe does once it no
// longer has the idempotency key, and records whom each card form is for.
type forgetfulStripe struct {
	*fakeStripe
	made     int
	sessions []string
}

func (s *forgetfulStripe) CreateCustomer(context.Context, string, string) (*stripego.Customer, error) {
	s.made++
	return &stripego.Customer{ID: fmt.Sprintf("cus_%d", s.made)}, nil
}

func (s *forgetfulStripe) CreateCheckoutSession(ctx context.Context, customer, returnURL string) (*stripego.CheckoutSession, error) {
	s.sessions = append(s.sessions, customer)
	return s.fakeStripe.CreateCheckoutSession(ctx, customer, returnURL)
}

// lateStore lets a second request run after the first has its Customer and
// before it has written it down.
type lateStore struct {
	*fakeStore
	beforeWrite func()
}

func (s *lateStore) SetStripeCustomer(ctx context.Context, account uuid.UUID, id string) (string, error) {
	if run := s.beforeWrite; run != nil {
		s.beforeWrite = nil
		run()
	}
	return s.fakeStore.SetStripeCustomer(ctx, account, id)
}

func TestTheFirstStripeCustomerStaysAndBothRequestsUseIt(t *testing.T) {
	store := &lateStore{fakeStore: newFakeStore()}
	stripeFake := &forgetfulStripe{fakeStripe: &fakeStripe{}}
	svc := billing.NewService(store, stripeFake, "")
	req := billing.PrepareAddPaymentMethodRequest{UserID: uuid.New(), Email: "user@example.com"}
	ask := func() {
		_, err := svc.PrepareAddPaymentMethod(context.Background(), req)
		require.NoError(t, err)
	}
	store.beforeWrite = ask // the second request gets to write first: cus_2

	ask()

	require.Equal(t, "cus_2", store.accountsByUser[req.UserID].stripeCustomerID)
	require.Equal(t, []string{"cus_2", "cus_2"}, stripeFake.sessions)
}

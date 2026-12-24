package stripe

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	stripego "github.com/stripe/stripe-go/v85"
)

func TestKeyLivemode(t *testing.T) {
	for key, want := range map[string]bool{"sk_live_x": true, "rk_live_x": true, "sk_test_x": false, "rk_test_x": false} {
		live, err := KeyLivemode(key)
		require.NoError(t, err)
		require.Equal(t, want, live, key)
	}
	for _, key := range []string{"", "whsec_secretpart", "pk_live_secretpart", "sk_org_secretpart", "secretpart"} {
		_, err := KeyLivemode(key)
		require.Error(t, err, key)
		require.NotContains(t, err.Error(), "secretpart")
	}
}

// idempotencyBackend answers a customer create as Stripe does: a key it has
// seen gets the first answer again, anything else makes a new Customer
// (docs.stripe.com/api/idempotent_requests).
type idempotencyBackend struct {
	invoiceTestBackend
	byKey map[string]string
	made  int
}

func (b *idempotencyBackend) Call(_, _, _ string, params stripego.ParamsContainer, v stripego.LastResponseSetter) error {
	key := stripego.StringValue(params.GetParams().IdempotencyKey)
	id := b.byKey[key]
	if id == "" {
		b.made++
		id = fmt.Sprintf("cus_%d", b.made)
		if key != "" {
			b.byKey[key] = id
		}
	}
	v.(*stripego.Customer).ID = id
	return nil
}

func TestTwoFirstCardRequestsMakeOneCustomer(t *testing.T) {
	backend := &idempotencyBackend{byKey: map[string]string{}}
	client := testRealClient(backend)
	for range 2 {
		cust, err := client.CreateCustomer(context.Background(), "acct-1", "a@example.com")
		require.NoError(t, err)
		require.Equal(t, "cus_1", cust.ID)
	}
	require.Equal(t, map[string]string{"create-customer-acct-1": "cus_1"}, backend.byKey)
}

// The consumer function may run 60 seconds (mirrorstack-infra stacks/billing.go).
func TestStripeCallsGiveUpWellBeforeTheFunctionDoes(t *testing.T) {
	require.LessOrEqual(t, newHTTPClient().Timeout, 20*time.Second)
}

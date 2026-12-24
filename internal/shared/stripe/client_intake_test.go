package stripe

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	stripego "github.com/stripe/stripe-go/v85"
	stripeclient "github.com/stripe/stripe-go/v85/client"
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
	stopClock(t)
	for range 2 {
		cust, err := client.CreateCustomer(context.Background(), "acct-1", "a@example.com")
		require.NoError(t, err)
		require.Equal(t, "cus_1", cust.ID)
	}
	require.Len(t, backend.byKey, 1)
	for key := range backend.byKey {
		require.Contains(t, key, "acct-1")
		require.NotContains(t, key, "example.com")
	}
}

// stopClock holds the clock of the customer key still and returns a way to move it.
func stopClock(t *testing.T) (advance func(time.Duration)) {
	at := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	timeNow = func() time.Time { return at }
	t.Cleanup(func() { timeNow = time.Now })
	return func(d time.Duration) { at = at.Add(d) }
}

// customerAPI is a Stripe API that answers a customer create over HTTP, so that
// stripe-go itself reads the answer. It follows docs.stripe.com/error-low-level:
// 409 while a request with the same key runs (nothing is saved), the saved
// answer for a key seen before (a 500 too), an idempotency_error for that key
// with other parameters.
type customerAPI struct {
	running int // the next creates that meet a request still running
	fail    int // the next executed creates that answer 500
	saved   map[string]savedAnswer
	keys    []string
	made    int
}

type savedAnswer struct {
	status       int
	params, body string
}

func (a *customerAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Idempotency-Key")
	a.keys = append(a.keys, key)
	if a.running > 0 {
		a.running--
		w.WriteHeader(http.StatusConflict)
		_, _ = io.WriteString(w, `{"error":{"type":"idempotency_error","code":"idempotency_key_in_use"}}`)
		return
	}
	body, _ := io.ReadAll(r.Body)
	got, seen := a.saved[key]
	switch {
	case seen && got.params != string(body):
		got = savedAnswer{status: http.StatusBadRequest, body: `{"error":{"type":"idempotency_error"}}`}
	case !seen && a.fail > 0:
		a.fail--
		got = savedAnswer{http.StatusInternalServerError, string(body), `{"error":{"type":"api_error"}}`}
		a.saved[key] = got
	case !seen:
		a.made++
		got = savedAnswer{http.StatusOK, string(body), fmt.Sprintf(`{"id":"cus_%d","object":"customer"}`, a.made)}
		a.saved[key] = got
	}
	w.WriteHeader(got.status)
	_, _ = io.WriteString(w, got.body)
}

func customerClient(t *testing.T, api *customerAPI) *realClient {
	api.saved = map[string]savedAnswer{}
	server := httptest.NewServer(api)
	t.Cleanup(server.Close)
	backends := newBackends()
	backends.API = stripego.GetBackendWithConfig(stripego.APIBackend, &stripego.BackendConfig{
		URL:               stripego.String(server.URL),
		MaxNetworkRetries: stripego.Int64(maxNetworkRetries),
		HTTPClient:        newHTTPClient(),
	})
	sc := &stripeclient.API{}
	sc.Init("sk_test_x", backends)
	return &realClient{sc: sc}
}

func TestAFailedCustomerCreateIsNotRepeatedForMoreThanAMinute(t *testing.T) {
	api := &customerAPI{fail: 1}
	client := customerClient(t, api)
	advance := stopClock(t)
	create := func() error {
		_, err := client.CreateCustomer(context.Background(), "acct-1", "a@example.com")
		return err
	}

	require.Error(t, create())
	require.Error(t, create(), "Stripe repeats the saved 500")
	advance(time.Minute)
	require.NoError(t, create())
}

func TestACustomerCreateWithAnotherEmailIsNotRefused(t *testing.T) {
	client := customerClient(t, &customerAPI{})
	stopClock(t)

	for _, email := range []string{"a@example.com", "b@example.com"} {
		_, err := client.CreateCustomer(context.Background(), "acct-1", email)
		require.NoError(t, err, email)
	}
}

func TestACustomerCreateStillRunningIsWaitedFor(t *testing.T) {
	waits := customerConflictWaits
	customerConflictWaits = []time.Duration{time.Millisecond, time.Millisecond}
	t.Cleanup(func() { customerConflictWaits = waits })
	api := &customerAPI{running: 2}
	client := customerClient(t, api)
	stopClock(t)

	cust, err := client.CreateCustomer(context.Background(), "acct-1", "a@example.com")

	require.NoError(t, err)
	require.Equal(t, "cus_1", cust.ID)
	require.Len(t, api.keys, 3)
	require.Equal(t, api.keys[0], api.keys[2], "the same key is sent again")
}

// The consumer function may run 60 seconds (mirrorstack-infra stacks/billing.go).
func TestStripeCallsGiveUpWellBeforeTheFunctionDoes(t *testing.T) {
	require.LessOrEqual(t, newHTTPClient().Timeout, 20*time.Second)
}

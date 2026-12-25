package webhook_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/mirrorstack-ai/billing-engine/internal/account/webhook"
	"github.com/mirrorstack-ai/billing-engine/internal/account/webhook/webhooktest"
)

// workStore runs a hook inside the work of a customer.updated event and counts
// how often that work started.
type workStore struct {
	*webhooktest.FakeStore
	started int
	during  func()
}

func (s *workStore) TouchAccountByStripeCustomer(ctx context.Context, id string) (bool, error) {
	s.started++
	if s.during != nil {
		s.during()
	}
	return s.FakeStore.TouchAccountByStripeCustomer(ctx, id)
}

func intakeRouter(s webhook.Store) *webhook.Router {
	c := &webhooktest.FakeChargeRetriever{}
	return webhook.NewRouter(&webhooktest.FakeVerifier{}, s, c, c, webhooktest.SilentLogger())
}

// Lambda tries a failed async call again after about one and two more minutes.
func TestIntake_CrashAfterTheMarkIsWorkedByTheSecondRetry(t *testing.T) {
	event := customerEvent("evt_crash", "customer.updated", "cus_x", "")
	start := time.Now()
	clock := start
	store := &workStore{FakeStore: webhooktest.NewFakeStore()}
	store.Now = func() time.Time { return clock }
	store.during = func() { panic("the invocation dies") }
	r := intakeRouter(store)
	require.Panics(t, func() { r.ProcessTrusted(context.Background(), event) })
	store.during = nil

	clock = start.Add(61 * time.Second)
	res := r.ProcessTrusted(context.Background(), event)
	require.Equal(t, 503, res.HTTPStatus, "never 200 while the mark is young")
	require.Equal(t, webhook.StatusInWork, res.Status)
	require.Equal(t, start, store.InWorkSince[event.ID], "the mark is left alone")

	clock = start.Add(181 * time.Second)
	require.Equal(t, webhook.StatusOK, r.ProcessTrusted(context.Background(), event).Status)
	require.Equal(t, webhook.StatusDuplicate, r.ProcessTrusted(context.Background(), event).Status)
	require.Equal(t, 2, store.started, "the run that died and the one that did it")
}

func TestIntake_SecondDeliveryDuringTheWork(t *testing.T) {
	event := customerEvent("evt_busy", "customer.updated", "cus_x", "")
	store := &workStore{FakeStore: webhooktest.NewFakeStore()}
	r := intakeRouter(store)
	var second webhook.Result
	store.during = func() {
		store.during = nil
		second = r.ProcessTrusted(context.Background(), event)
	}

	require.Equal(t, webhook.StatusOK, r.ProcessTrusted(context.Background(), event).Status)
	require.Equal(t, 503, second.HTTPStatus)
	after := r.ProcessTrusted(context.Background(), event)
	require.Equal(t, 200, after.HTTPStatus)
	require.Equal(t, webhook.StatusDuplicate, after.Status)
	require.Equal(t, 1, store.started)
}

func TestIntake_EventOfTheOtherModeChangesNothing(t *testing.T) {
	for _, live := range []bool{true, false} {
		var logs bytes.Buffer
		event := customerEvent("evt_mode", "customer.updated", "cus_planted_payload", "")
		event.Livemode = !live
		store := &workStore{FakeStore: webhooktest.NewFakeStore()}
		c := &webhooktest.FakeChargeRetriever{}
		r := webhook.NewRouter(&webhooktest.FakeVerifier{Event: event}, store, c, c,
			slog.New(slog.NewJSONHandler(&logs, nil))).WithExpectedLivemode(live)

		for _, res := range []webhook.Result{
			r.ProcessTrusted(context.Background(), event),
			r.Process(context.Background(), []byte(`{}`), "sig"),
		} {
			require.Equal(t, 200, res.HTTPStatus)
			require.Equal(t, webhook.StatusWrongMode, res.Status)
		}
		require.Empty(t, store.Processed)
		require.Zero(t, store.started)
		require.Equal(t, 2, strings.Count(logs.String(), `"msg":"webhook livemode mismatch"`))
		require.Equal(t, 2, strings.Count(logs.String(), "\n"), "one line per delivery")
		require.NotContains(t, logs.String(), "cus_planted_payload")

		event.Livemode = live
		require.Equal(t, webhook.StatusOK, r.ProcessTrusted(context.Background(), event).Status)
		require.Equal(t, 1, store.started)
	}
}

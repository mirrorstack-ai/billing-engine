package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/mirrorstack-ai/billing-engine/internal/account/cycle"
	"github.com/mirrorstack-ai/billing-engine/internal/account/legacyrestamp"
	"github.com/mirrorstack-ai/billing-engine/internal/billingperiod"
	billingstripe "github.com/mirrorstack-ai/billing-engine/internal/shared/stripe"
)

// The per-account anchored window math (AnchoredJustClosed, clamping,
// contiguity) is unit-tested in internal/billingperiod; the cycle driver here
// only threads each account's anchor day into it. TestTally covers the
// charge-summary classification the driver still owns.

// TestTally covers every classification arm — including the RunStatusFailed arm
// added so a failed run is never silently uncounted (a non-nil failed summary
// path, even though RunBillingCycle returns (nil, err) on charge failure today).
func TestTally(t *testing.T) {
	acct := uuid.New()
	for _, tc := range []struct {
		name    string
		summary *cycle.ChargeSummary
		check   func(t *testing.T, r cycleResult)
	}{
		{
			name:    "already run (invoiced exists)",
			summary: &cycle.ChargeSummary{FirstRun: false},
			check:   func(t *testing.T, r cycleResult) { require.Equal(t, 1, r.AlreadyRun) },
		},
		{
			name:    "skipped no pm",
			summary: &cycle.ChargeSummary{FirstRun: true, Status: cycle.RunStatusSkippedNoPM, ArrearsMicros: 1_000},
			check:   func(t *testing.T, r cycleResult) { require.Equal(t, 1, r.SkippedNoPM) },
		},
		{
			name:    "failed",
			summary: &cycle.ChargeSummary{FirstRun: true, Status: cycle.RunStatusFailed, ArrearsMicros: 1_000},
			check:   func(t *testing.T, r cycleResult) { require.Equal(t, 1, r.FailedRuns) },
		},
		{
			name:    "zero arrears",
			summary: &cycle.ChargeSummary{FirstRun: true, Status: cycle.RunStatusInvoiced, ArrearsMicros: 0},
			check:   func(t *testing.T, r cycleResult) { require.Equal(t, 1, r.ZeroArrears) },
		},
		{
			name:    "charged",
			summary: &cycle.ChargeSummary{FirstRun: true, Status: cycle.RunStatusInvoiced, ArrearsMicros: 1_000, ChargedCents: 1},
			check:   func(t *testing.T, r cycleResult) { require.Equal(t, 1, r.Charged) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var r cycleResult
			tally(&r, acct, tc.summary)
			tc.check(t, r)
		})
	}
}

type fakeLegacyRestampRunner struct {
	inputs  []uuid.UUID
	results []legacyrestamp.Result
	errs    []error
}

func (r *fakeLegacyRestampRunner) RunPage(
	_ context.Context,
	after uuid.UUID,
) (legacyrestamp.Result, error) {
	r.inputs = append(r.inputs, after)
	index := len(r.inputs) - 1
	return r.results[index], r.errs[index]
}

func TestLegacyRestampHandlerStableCursorAndReleaseEvidence(t *testing.T) {
	after := uuid.MustParse("00000000-0000-4000-8000-000000000010")
	next := uuid.MustParse("00000000-0000-4000-8000-000000000020")
	cfg := legacyrestamp.Config{
		Enabled:    true,
		CoreSHA:    "1111111111111111111111111111111111111111",
		BillingSHA: "2222222222222222222222222222222222222222",
	}
	runner := &fakeLegacyRestampRunner{
		results: []legacyrestamp.Result{{
			Scanned: 10, Delivered: 10, TotalOwners: 20,
			NextCursor: next.String(),
		}},
		errs: []error{nil},
	}

	response, err := legacyRestampHandler(runner, cfg)(
		context.Background(),
		legacyRestampRequest{AfterAccountID: after.String()},
	)

	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{after}, runner.inputs)
	require.Equal(t, legacyRestampResponse{
		NextAfterAccountID: next.String(),
		Attempted:          10,
		Succeeded:          10,
		TotalOwners:        20,
		CoreManifestSHA:    cfg.CoreSHA,
		BillingEngineSHA:   cfg.BillingSHA,
	}, response)

	payload, err := json.Marshal(response)
	require.NoError(t, err)
	var shape map[string]any
	require.NoError(t, json.Unmarshal(payload, &shape))
	require.ElementsMatch(t, []string{
		"complete",
		"next_after_account_id",
		"attempted",
		"succeeded",
		"failed",
		"blocked",
		"total_owners",
		"core_manifest_sha",
		"billing_engine_sha",
	}, mapKeys(shape))
}

func TestLegacyRestampHandlerMalformedCursorNeverRunsPage(t *testing.T) {
	runner := &fakeLegacyRestampRunner{}
	_, err := legacyRestampHandler(runner, legacyrestamp.Config{})(
		context.Background(),
		legacyRestampRequest{AfterAccountID: "not-a-uuid"},
	)
	require.Error(t, err)
	require.Empty(t, runner.inputs)
}

func TestLegacyRestampHandlerFailedPageReturnsErrorAndRetainedCursor(t *testing.T) {
	after := uuid.MustParse("00000000-0000-4000-8000-000000000010")
	pageErr := errors.New("one owner POST failed")
	runner := &fakeLegacyRestampRunner{
		results: []legacyrestamp.Result{{
			Scanned: 10, Delivered: 9, Failed: 1,
			NextCursor: after.String(),
		}},
		errs: []error{pageErr},
	}

	response, err := legacyRestampHandler(
		runner,
		legacyrestamp.Config{
			CoreSHA:    "1111111111111111111111111111111111111111",
			BillingSHA: "2222222222222222222222222222222222222222",
		},
	)(
		context.Background(),
		legacyRestampRequest{AfterAccountID: after.String()},
	)

	require.ErrorIs(t, err, pageErr)
	require.Equal(t, after.String(), response.NextAfterAccountID)
	require.Equal(t, 1, response.Failed)
}

func mapKeys(values map[string]any) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	return keys
}

type fakeUnactivatedRoller struct {
	candidates []uuid.UUID
	calls      map[uuid.UUID][][2]time.Time
	fail       map[uuid.UUID]error
	unpriced   map[uuid.UUID][]cycle.UnpricedMetric
}

func (f *fakeUnactivatedRoller) UnactivatedAccountsWithUsage(context.Context, time.Time, time.Time) ([]uuid.UUID, error) {
	return f.candidates, nil
}

func (f *fakeUnactivatedRoller) RollupPeriod(_ context.Context, id uuid.UUID, start, end time.Time) (*cycle.RollupSummary, error) {
	if f.calls == nil {
		f.calls = make(map[uuid.UUID][][2]time.Time)
	}
	f.calls[id] = append(f.calls[id], [2]time.Time{start, end})
	if err := f.fail[id]; err != nil {
		return nil, err
	}
	return &cycle.RollupSummary{UnpricedCustomMetrics: f.unpriced[id]}, nil
}

// billing-engine#121: an unpriced custom line a card-less rollup priced at 0
// reaches the run summary's count — summed across accounts, and never from an
// account whose rollup failed.
func TestRunUnactivatedRollup_TotalsUnpricedCustomMetrics(t *testing.T) {
	a, b, bad := uuid.New(), uuid.New(), uuid.New()
	mod := uuid.New()
	fake := &fakeUnactivatedRoller{
		candidates: []uuid.UUID{a, b, bad},
		fail:       map[uuid.UUID]error{bad: errors.New("boom")},
		unpriced: map[uuid.UUID][]cycle.UnpricedMetric{
			a:   {{ModuleID: mod, Metric: "orders.placed", ModuleVersion: "1.0.0"}, {ModuleID: mod, Metric: "orders.placed", ModuleVersion: "1.1.0"}},
			b:   {{ModuleID: mod, Metric: "orders.placed", ModuleVersion: "1.1.0"}},
			bad: {{ModuleID: mod, Metric: "never.counted"}},
		},
	}
	res := cycleResult{}
	runUnactivatedRollup(context.Background(), fake, time.Now().UTC(), nil, &res)
	require.Equal(t, 3, res.UnpricedCustomMetrics)
	require.Equal(t, 2, res.UnactivatedRolledUp)
	require.Equal(t, 1, res.UnactivatedFailed)
}

func TestRunUnactivatedRollup_RollsUpEveryCandidateAndNeverCharges(t *testing.T) {
	// The fake implements the deliberately narrow interface, which has no charge
	// method: "never charges" is therefore enforced structurally at compile time.
	ids := []uuid.UUID{uuid.New(), uuid.New()}
	fake := &fakeUnactivatedRoller{candidates: ids}
	res := cycleResult{}
	at := time.Date(2026, 8, 2, 12, 0, 0, 0, time.UTC)
	runUnactivatedRollup(context.Background(), fake, at, nil, &res)
	start, end := billingperiod.AnchoredJustClosed(at, billingperiod.DefaultAnchorDay)
	require.Equal(t, 2, res.UnactivatedCandidates)
	require.Equal(t, 2, res.UnactivatedRolledUp)
	for _, id := range ids {
		require.Equal(t, [][2]time.Time{{start, end}}, fake.calls[id])
	}
}

func TestRunUnactivatedRollup_SkipsAlreadyProcessedAccounts(t *testing.T) {
	id := uuid.New()
	fake := &fakeUnactivatedRoller{candidates: []uuid.UUID{id}}
	res := cycleResult{}
	runUnactivatedRollup(context.Background(), fake, time.Now().UTC(), map[uuid.UUID]bool{id: true}, &res)
	require.Empty(t, fake.calls[id])
	require.Zero(t, res.UnactivatedRolledUp)
}

func TestRunUnactivatedRollup_PerAccountFailureIsCountedNotFatal(t *testing.T) {
	bad, good := uuid.New(), uuid.New()
	fake := &fakeUnactivatedRoller{candidates: []uuid.UUID{bad, good}, fail: map[uuid.UUID]error{bad: errors.New("boom")}}
	res := cycleResult{}
	runUnactivatedRollup(context.Background(), fake, time.Now().UTC(), nil, &res)
	require.Equal(t, 1, res.UnactivatedFailed)
	require.Equal(t, 1, res.UnactivatedRolledUp)
	require.Len(t, fake.calls[good], 1)
}

// runStore is the part of the cycle store one run of these tests reaches. The
// embedded nil Store makes any other call a panic, never a silent zero.
type runStore struct {
	cycle.Store
	accounts   []cycle.AccountAnchor
	failClose  uuid.UUID // this account's close stops at its first step
	failList   error
	cardless   []uuid.UUID
	failCards  error // the list of card-less accounts
	raws       []cycle.RawAggregate
	price      int64
	collection cycle.AccountCollection
	charged    *int64
}

func (s runStore) ActivatedAccounts(context.Context) ([]cycle.AccountAnchor, error) {
	return s.accounts, s.failList
}

func (s runStore) UnactivatedAccountsWithUsage(context.Context, time.Time, time.Time) ([]uuid.UUID, error) {
	return s.cardless, s.failCards
}

func (s runStore) LatestClosedPeriodEnd(context.Context, uuid.UUID) (time.Time, bool, error) {
	return time.Time{}, false, nil
}

func (s runStore) OpenPeriodForAccount(_ context.Context, id uuid.UUID, _, _ time.Time) (uuid.UUID, error) {
	if id == s.failClose {
		return uuid.Nil, errors.New("boom")
	}
	return uuid.New(), nil
}

func (s runStore) RawAggregates(context.Context, uuid.UUID, time.Time, time.Time) ([]cycle.RawAggregate, error) {
	return s.raws, nil
}

func (s runStore) MetricPriceMicros(context.Context, uuid.UUID, string, string, string) (int64, bool, error) {
	return s.price, true, nil
}

func (s runStore) UpsertUsageAggregate(_ context.Context, _, _ uuid.UUID, a cycle.MetricAggregate) error {
	*s.charged += a.ChargedMicros
	return nil
}

func (s runStore) PeriodChargedTotal(context.Context, uuid.UUID, time.Time, time.Time) (int64, error) {
	return *s.charged, nil
}

func (s runStore) LiveAppsCreatedBefore(context.Context, uuid.UUID, time.Time, int) ([]cycle.AppModuleCount, error) {
	return nil, nil
}

func (s runStore) CountLiveDomainsActivatedBefore(context.Context, uuid.UUID, time.Time) (int, error) {
	return 0, nil
}

func (s runStore) CountOngoingOverModuleTimers(context.Context, uuid.UUID, int, time.Time) (int, error) {
	return 0, nil
}

func (s runStore) InsertBillingRun(context.Context, uuid.UUID, time.Time, time.Time) (uuid.UUID, bool, bool, bool, error) {
	return uuid.New(), true, false, false, nil
}

func (s runStore) BillingRunFrozenCharge(context.Context, uuid.UUID) (cycle.FrozenBoundaryCharge, bool, error) {
	return cycle.FrozenBoundaryCharge{}, false, nil
}

func (s runStore) AccountCollection(context.Context, uuid.UUID) (cycle.AccountCollection, error) {
	return s.collection, nil
}

func (s runStore) MemberHighWater(context.Context, uuid.UUID, time.Time, time.Time) ([]cycle.MemberHighWater, error) {
	return nil, nil
}

func (s runStore) ApplyDuePlanChanges(context.Context, uuid.UUID, time.Time) (int, error) {
	return 0, nil
}

func (s runStore) HasUnpaidInvoice(context.Context, uuid.UUID) (bool, error) { return false, nil }

func (s runStore) TightenAndMarkRun(context.Context, uuid.UUID, cycle.AccountCollection, uuid.UUID, cycle.BillingRunStatus) error {
	return nil
}

func (s runStore) MarkBillingRun(context.Context, uuid.UUID, cycle.BillingRunStatus, string, int64) error {
	return nil
}

// noStripe panics on any provider call: a run that must not charge cannot reach it.
type noStripe struct{ billingstripe.Client }

// loggedSummary is the run-summary line as an alarm reads it.
func loggedSummary(t *testing.T, res *cycleResult) map[string]any {
	t.Helper()
	var line bytes.Buffer
	slog.New(slog.NewJSONHandler(&line, nil)).Info("run complete", res.summary()...)
	var fields map[string]any
	require.NoError(t, json.Unmarshal(line.Bytes(), &fields))
	return fields
}

func TestRunCycle_AFailedAccountIsInTheRunSummary(t *testing.T) {
	good, bad := uuid.New(), uuid.New()
	at := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	store := runStore{accounts: []cycle.AccountAnchor{
		{ID: bad, ActivatedAt: at.AddDate(0, -3, 0)}, {ID: good, ActivatedAt: at.AddDate(0, -3, 0)},
	}}

	res := runCycle(context.Background(), cycle.NewService(store, nil), at)
	fields := loggedSummary(t, &res)
	for _, name := range []string{"failed_accounts", "list_failed", "set_aside_lines", "skipped_prepaid", "skipped_ceiling"} {
		require.Contains(t, fields, name, "a healthy run writes every field")
		require.EqualValues(t, 0, fields[name], name)
	}

	store.failClose = bad
	res = runCycle(context.Background(), cycle.NewService(store, nil), at)
	require.EqualValues(t, 1, loggedSummary(t, &res)["failed_accounts"])
	require.Equal(t, 1, res.Failed)
}

func TestRunCycle_AnUnreadableAccountListIsInTheRunSummary(t *testing.T) {
	at := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	for name, store := range map[string]runStore{
		"accounts with a card":    {failList: errors.New("boom")},
		"accounts without a card": {failCards: errors.New("boom")},
	} {
		t.Run(name, func(t *testing.T) {
			res := runCycle(context.Background(), cycle.NewService(store, nil), at)
			fields := loggedSummary(t, &res)
			require.EqualValues(t, 1, fields["list_failed"])
			require.EqualValues(t, 0, fields["failed_accounts"], "no account is known, so none can be counted")
		})
	}
}

func TestRunCycle_ASetAsideLineIsInTheRunSummary(t *testing.T) {
	at := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	for name, store := range map[string]runStore{
		"account with a card":    {accounts: []cycle.AccountAnchor{{ID: uuid.New(), ActivatedAt: at.AddDate(0, -3, 0)}}},
		"account without a card": {cardless: []uuid.UUID{uuid.New()}},
	} {
		t.Run(name, func(t *testing.T) {
			store.raws = []cycle.RawAggregate{
				{AppID: uuid.New(), ModuleID: uuid.New(), Metric: "broken", Kind: "sum", BillableQuantity: "1" + strings.Repeat("0", 300)},
				{AppID: uuid.New(), ModuleID: uuid.New(), Metric: "orders.placed", Kind: "sum", BillableQuantity: "400"},
			}
			store.price = 50_000
			store.charged = new(int64)
			store.collection = cycle.AccountCollection{Mode: cycle.BillingModePrepaid} // ends the run after the rollup

			res := runCycle(context.Background(), cycle.NewService(store, noStripe{}), at)
			fields := loggedSummary(t, &res)
			require.EqualValues(t, 1, fields["set_aside_lines"])
			require.EqualValues(t, 0, fields["failed_accounts"])
			require.EqualValues(t, 20_000_000, *store.charged, "the good line is billed in full")
		})
	}
}

// A wrong line under the line maximum is priced like any other, so it counts
// towards the credit limit or the spend ceiling. The account is then not
// charged, and the run summary says so.
func TestRunCycle_AnAccountHeldByABrokenLineUnderTheMaximumIsCounted(t *testing.T) {
	at := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	line := func(metric, quantity string) cycle.RawAggregate {
		return cycle.RawAggregate{AppID: uuid.New(), ModuleID: uuid.New(), Metric: metric, Kind: "sum", BillableQuantity: quantity}
	}
	for _, tc := range []struct {
		field, other string
		collection   cycle.AccountCollection
	}{
		{"skipped_prepaid", "skipped_ceiling", cycle.AccountCollection{Mode: cycle.BillingModeArrears, CreditLimitMicros: 25_000_000}},
		{"skipped_ceiling", "skipped_prepaid", cycle.AccountCollection{
			Mode: cycle.BillingModeArrears, CreditLimitMicros: 25_000_000, HasSpendCeiling: true, SpendCeilingMicros: 25_000_000}},
	} {
		t.Run(tc.field, func(t *testing.T) {
			res := runCycle(context.Background(), cycle.NewService(runStore{
				accounts:   []cycle.AccountAnchor{{ID: uuid.New(), ActivatedAt: at.AddDate(0, -3, 0)}},
				raws:       []cycle.RawAggregate{line("orders.placed", "400"), line("broken", "10000000000")},
				price:      50_000,
				collection: tc.collection,
				charged:    new(int64),
			}, noStripe{}), at)
			fields := loggedSummary(t, &res)
			require.EqualValues(t, 1, fields[tc.field])
			require.EqualValues(t, 0, fields[tc.other])
			require.EqualValues(t, 0, fields["set_aside_lines"], "the line is under the maximum")
			require.EqualValues(t, 0, fields["failed_accounts"])
			require.EqualValues(t, 0, fields["charged"])
		})
	}
}

func TestFailAccount_CountsAnAccountOnceHoweverManyStepsFail(t *testing.T) {
	var res cycleResult
	a, b := uuid.New(), uuid.New()
	res.failAccount(a)
	res.failAccount(a)
	res.failAccount(b)
	require.EqualValues(t, 2, loggedSummary(t, &res)["failed_accounts"])
	require.Equal(t, 3, res.Failed)
}

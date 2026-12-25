package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mirrorstack-ai/billing-engine/internal/account/catchup"
	"github.com/mirrorstack-ai/billing-engine/internal/account/usage"
	"github.com/mirrorstack-ai/billing-engine/internal/shared/cloudflare"
)

// storeHistory answers catchup.History from the fake store, the way PgHistory
// answers it from ms_billing.usage_events.
type storeHistory struct {
	store *fakeStore
	err   error
}

func (h storeHistory) NewestHour(_ context.Context, metrics []string) (time.Time, error) {
	var newest time.Time
	for _, ev := range h.store.events {
		if slices.Contains(metrics, ev.Metric) && ev.RecordedAt.After(newest) {
			newest = ev.RecordedAt
		}
	}
	return newest, h.err
}

func (h storeHistory) WaitStart(_ context.Context, sync string) (time.Time, error) {
	return h.store.waits[sync], h.err
}

func (h storeHistory) StartWait(_ context.Context, sync string, at time.Time) error {
	if h.store.waits == nil {
		h.store.waits = map[string]time.Time{}
	}
	if h.store.waits[sync].IsZero() {
		h.store.waits[sync] = at
	}
	return h.err
}

func (h storeHistory) EndWait(_ context.Context, sync string) error {
	delete(h.store.waits, sync)
	return h.err
}

func (h storeHistory) FirstStored(_ context.Context, metrics []string, hour time.Time) (time.Time, error) {
	var first time.Time
	for id, ev := range h.store.events {
		if !slices.Contains(metrics, ev.Metric) || !ev.RecordedAt.Equal(hour) {
			continue
		}
		if in := h.store.ingested[id]; first.IsZero() || in.Before(first) {
			first = in
		}
	}
	return first, h.err
}

func history(store *fakeStore) storeHistory { return storeHistory{store: store} }

var (
	appA = uuid.MustParse("aaaaaaaa-0000-4000-8000-000000000001")
	appB = uuid.MustParse("bbbbbbbb-0000-4000-8000-000000000002")
)

// base is the top of the hour of the last run before each gap.
var base = time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)

func hour(n int) time.Time { return base.Add(time.Duration(n) * time.Hour) }

// trafficFrom gives both apps one row in every hour of [first, last].
func trafficFrom(first, last int) *fakeCF {
	rows := map[time.Time][]cloudflare.EgressRow{}
	for n := first; n <= last; n++ {
		rows[hour(n)] = []cloudflare.EgressRow{
			{AppID: appA.String(), Bytes: bytesPerGiB},
			{AppID: appB.String(), Bytes: bytesPerGiB},
		}
	}
	return &fakeCF{rowsByStart: rows}
}

// runAt is one scheduled run, 7 minutes after the top of hour n.
func runAt(store *fakeStore, cf cloudflare.AnalyticsQuerier, n int) syncResult {
	store.now = hour(n).Add(7 * time.Minute)
	return syncEgress(context.Background(), newSvc(store), cf, history(store), store.now)
}

func stored(store *fakeStore, app uuid.UUID, n int) bool {
	_, ok := store.events[egressEventID(cdnEgressMetric, app, "", hour(n))]
	return ok
}

func failHour(store *fakeStore, app uuid.UUID, n int) {
	store.insertErr = errors.New("insert refused")
	store.failEventID = egressEventID(cdnEgressMetric, app, "", hour(n))
}

func TestCatchUp_StoresEveryHourOfATenHourGap(t *testing.T) {
	store := newFakeStore()
	cf := trafficFrom(-3, 9)
	require.False(t, runAt(store, cf, 0).Failed)

	res := runAt(store, cf, 10)

	require.False(t, res.Failed, res.Err)
	for n := -3; n <= 9; n++ {
		assert.True(t, stored(store, appA, n), "hour %d", n)
	}
	assert.Len(t, store.events, 26)
}

func TestCatchUp_NextRunBeginsWithTheUnfinishedHour(t *testing.T) {
	store := newFakeStore()
	cf := trafficFrom(-3, 10)
	require.False(t, runAt(store, cf, 0).Failed)
	failHour(store, appA, 4) // the fifth missing hour

	res := runAt(store, cf, 10)

	require.True(t, res.Failed)
	assert.True(t, stored(store, appB, 4), "the other parts of the hour are stored")
	assert.False(t, stored(store, appA, 5), "the run stops at the unfinished hour")
	assert.Equal(t, 3, res.RowErrors, "the failed part is tried three times")

	store.insertErr = nil
	res = runAt(store, cf, 11)

	require.False(t, res.Failed, res.Err)
	for n := 4; n <= 10; n++ {
		assert.True(t, stored(store, appA, n), "hour %d", n)
		assert.True(t, stored(store, appB, n), "hour %d", n)
	}
}

func TestCatchUp_GoesOnAfterADayAtOneHour(t *testing.T) {
	store := newFakeStore()
	cf := trafficFrom(-3, 40)
	require.False(t, runAt(store, cf, 0).Failed)
	failHour(store, appA, 4)

	for n := 10; n < 34; n++ {
		require.True(t, runAt(store, cf, n).Failed)
		require.False(t, stored(store, appB, 5), "run at hour %d", n)
	}
	res := runAt(store, cf, 34) // 24 h after hour 4 was first tried

	assert.True(t, res.Failed, "a run that leaves a part out ends with an error")
	for n := 5; n <= 33; n++ {
		assert.True(t, stored(store, appA, n), "hour %d", n)
		assert.True(t, stored(store, appB, n), "hour %d", n)
	}
	assert.False(t, stored(store, appA, 4))
}

// alwaysFails refuses every row of appA with err, in every hour.
func alwaysFails(store *fakeStore, err error) {
	store.refuse = func(ev usage.UsageEvent) error {
		if ev.AppID == appA {
			return err
		}
		return nil
	}
}

func TestCatchUp_APartThatFailsInEveryHourCostsOneDayNotOneDayPerHour(t *testing.T) {
	store := newFakeStore()
	cf := trafficFrom(-3, 40)
	require.False(t, runAt(store, cf, 0).Failed)
	alwaysFails(store, errors.New("insert refused"))

	require.True(t, runAt(store, cf, 10).Failed)
	require.False(t, stored(store, appB, 1))
	require.True(t, runAt(store, cf, 34).Failed)

	for n := 0; n <= 33; n++ {
		assert.True(t, stored(store, appB, n), "hour %d", n)
	}
}

func TestCatchUp_ALongGapNeverPassesAnHourTheSourceDoesNotAnswer(t *testing.T) {
	store := newFakeStore()
	cf := trafficFrom(-3, 25)
	require.False(t, runAt(store, cf, 0).Failed)
	cf.failEgress = map[time.Time]int{}
	for n := -1; n <= 5; n++ {
		cf.failEgress[hour(n)] = catchup.Tries
	}

	require.True(t, runAt(store, cf, 26).Failed)
	assert.Len(t, store.events, 6, "nothing later is stored, so no hour is left behind")

	cf.failEgress = nil
	require.False(t, runAt(store, cf, 27).Failed)
	for n := -3; n <= 25; n++ {
		assert.True(t, stored(store, appA, n), "hour %d", n)
	}
}

func TestCatchUp_ALongGapKeepsTheWaitForAFailedPart(t *testing.T) {
	store := newFakeStore()
	cf := trafficFrom(-3, 26)
	// appA fails in the newest hour stored before the gap, and in a missed one.
	store.refuse = func(ev usage.UsageEvent) error {
		if ev.AppID == appA && (ev.RecordedAt.Equal(hour(-1)) || ev.RecordedAt.Equal(hour(4))) {
			return errors.New("insert refused")
		}
		return nil
	}
	require.False(t, runAt(store, cf, 0).Failed)

	require.True(t, runAt(store, cf, 26).Failed)
	assert.True(t, stored(store, appB, 4))
	assert.False(t, stored(store, appB, 5), "the run waits at the missed hour")

	store.refuse = nil
	require.False(t, runAt(store, cf, 27).Failed)
	assert.True(t, stored(store, appA, 4))
}

func TestCatchUp_AServedWaitDoesNotPassASourceThatStoppedAnswering(t *testing.T) {
	store := newFakeStore()
	cf := trafficFrom(-3, 33)
	require.False(t, runAt(store, cf, 0).Failed)
	failHour(store, appA, 4)
	require.True(t, runAt(store, cf, 10).Failed)
	cf.failEgress = map[time.Time]int{}
	for n := 4; n <= 8; n++ {
		cf.failEgress[hour(n)] = catchup.Tries
	}

	require.True(t, runAt(store, cf, 34).Failed) // a day after hour 4 was first tried
	assert.False(t, stored(store, appB, 9), "nothing of the hour: the run stays")

	cf.failEgress, store.insertErr = nil, nil
	require.False(t, runAt(store, cf, 35).Failed)
	for n := 4; n <= 33; n++ {
		assert.True(t, stored(store, appA, n), "hour %d", n)
	}
}

func TestCatchUp_ARowRefusedForGoodNeverStopsTheRun(t *testing.T) {
	store := newFakeStore()
	cf := trafficFrom(-3, 9)
	require.False(t, runAt(store, cf, 0).Failed)
	// The answer of the real insert for a retired organization's app:
	// assert_org_billing_active_many, migration 052.
	alwaysFails(store, &pgconn.PgError{Code: "55000", Message: "organization billing principal is retired"})

	res := runAt(store, cf, 10)

	require.False(t, res.Failed, res.Err)
	assert.Equal(t, res.RowErrors, res.Refused)
	for n := 0; n <= 9; n++ {
		assert.True(t, stored(store, appB, n), "hour %d", n)
	}
}

func TestCatchUp_APassingFailureIsTriedAgainInTheSameRun(t *testing.T) {
	for name, failures := range map[string]func(*fakeCF){
		"byte query":    func(cf *fakeCF) { cf.failEgress = map[time.Time]int{hour(4): 2} },
		"request query": func(cf *fakeCF) { cf.failRequest = map[time.Time]int{hour(4): 2} },
	} {
		t.Run(name, func(t *testing.T) {
			store := newFakeStore()
			cf := trafficFrom(-3, 9)
			require.False(t, runAt(store, cf, 0).Failed)
			failures(cf)

			res := runAt(store, cf, 10)

			require.False(t, res.Failed, res.Err)
			assert.True(t, stored(store, appA, 9))
			assert.Len(t, store.events, 26)
		})
	}
}

func TestCatchUp_WithoutAGapARunReadsTheSameThreeHours(t *testing.T) {
	for name, last := range map[string]int{"an hour ago": -1, "three hours ago": -3} {
		t.Run(name, func(t *testing.T) {
			store := newFakeStore()
			require.False(t, runAt(store, trafficFrom(last, last), last+1).Failed)
			cf := trafficFrom(-3, -1)

			require.False(t, runAt(store, cf, 0).Failed)

			assert.Equal(t, []hourWindow{
				{start: hour(-3), end: hour(-2)},
				{start: hour(-2), end: hour(-1)},
				{start: hour(-1), end: hour(0)},
			}, cf.queried)
		})
	}
}

func TestCatchUp_WithoutAGapAFailedRowDoesNotStopTheRun(t *testing.T) {
	store := newFakeStore()
	cf := trafficFrom(-3, -1)
	failHour(store, appA, -3)

	res := runAt(store, cf, 0)

	assert.False(t, res.Failed)
	assert.Equal(t, 1, res.RowErrors)
	assert.True(t, stored(store, appA, -1))
}

func TestCatchUp_GoesBackSevenDaysAtMost(t *testing.T) {
	store := newFakeStore()
	cf := trafficFrom(-200, 499)
	require.False(t, runAt(store, cf, -197).Failed)

	require.False(t, runAt(store, cf, 500).Failed)

	assert.False(t, stored(store, appA, 500-169))
	assert.True(t, stored(store, appA, 500-168))
	assert.True(t, stored(store, appA, 499))
}

func TestCatchUp_AQuietWeekCostsOneQueryADay(t *testing.T) {
	store := newFakeStore()
	require.False(t, runAt(store, trafficFrom(-3, -1), 0).Failed)
	cf := trafficFrom(-3, -1)

	require.False(t, runAt(store, cf, 143).Failed)

	// Six days: one query each, and the day holding the newest stored hour is
	// then read hour by hour.
	assert.Len(t, cf.queried, 6+24)
}

func TestCatchUp_UnknownProgressStoresNothing(t *testing.T) {
	store := newFakeStore()
	cf := trafficFrom(-3, -1)
	h := history(store)
	h.err = errors.New("database is down")

	res := syncEgress(context.Background(), newSvc(store), cf, h, hour(0))

	assert.True(t, res.Failed)
	assert.Empty(t, cf.queried)
	assert.Empty(t, store.events)
}

// The source may give a higher number when an hour is read a second time. The
// store keeps the first one and refuses the second: the hour is stored.
func TestCatchUp_AHigherSecondReadingCountsAsStored(t *testing.T) {
	for name, next := range map[string]struct{ last, run int }{
		"after four quiet hours": {last: 4, run: 5},
		"after a gap":            {last: 9, run: 10},
	} {
		t.Run(name, func(t *testing.T) {
			store := newFakeStore()
			cf := trafficFrom(-1, -1)
			require.False(t, runAt(store, cf, 0).Failed)
			cf = trafficFrom(next.last, next.last)
			cf.rowsByStart[hour(-1)] = []cloudflare.EgressRow{
				{AppID: appA.String(), Bytes: 2 * bytesPerGiB},
				{AppID: appB.String(), Bytes: 2 * bytesPerGiB},
			}

			res := runAt(store, cf, next.run)

			require.False(t, res.Failed, res.Err)
			assert.Zero(t, res.RowErrors)
			assert.Equal(t, 2, res.Deduped, "one try, both rows count as stored")
			assert.True(t, stored(store, appA, next.last))
			assert.Equal(t, 1.0, store.events[egressEventID(cdnEgressMetric, appA, "", hour(-1))].Value)
		})
	}
}

// A part that fails 3 or 4 hours before the run is waited for, also by the run
// after it, which finds rows the first one stored.
func TestCatchUp_TheLastHoursOfAGapKeepTheWait(t *testing.T) {
	for _, gap := range []int{5, 6, 26} {
		for _, back := range []int{3, 4} {
			t.Run(fmt.Sprintf("gap %d, %d hours back", gap, back), func(t *testing.T) {
				store := newFakeStore()
				cf := trafficFrom(-3, gap+2)
				require.False(t, runAt(store, cf, 0).Failed)
				failed := gap - back
				failHour(store, appA, failed)

				for _, run := range []int{gap, gap + 1} {
					require.True(t, runAt(store, cf, run).Failed)
					require.False(t, stored(store, appB, failed+1), "the run at %d stays", run)
				}
				store.insertErr = nil
				require.False(t, runAt(store, cf, gap+2).Failed)
				assert.True(t, stored(store, appA, failed))
			})
		}
	}
}

// The runs stop again right after the first one stopped. Its rows of the failed
// hour were stored an hour after it began, and are still not from before the gap.
func TestCatchUp_ARunDoesNotTakeItsOwnRowsForOldOnes(t *testing.T) {
	store := newFakeStore()
	cf := trafficFrom(-3, 20)
	require.False(t, runAt(store, cf, 0).Failed)
	failHour(store, appA, 9)
	require.True(t, runAt(store, cf, 10).Failed)

	require.True(t, runAt(store, cf, 15).Failed)

	assert.False(t, stored(store, appB, 10), "the run waits at hour 9")
}

// A run that stopped because a query failed started no wait, and may have stored
// a part of the hour some hours after it began.
func TestCatchUp_RowsStoredLateAreNotFromBeforeTheGap(t *testing.T) {
	store := newFakeStore()
	cf := trafficFrom(-3, 12)
	require.False(t, runAt(store, cf, 0).Failed)
	cf.failRequest = map[time.Time]int{hour(6): catchup.Tries}
	require.True(t, runAt(store, cf, 10).Failed)
	require.True(t, stored(store, appA, 6))
	store.refuse = func(ev usage.UsageEvent) error {
		if ev.AppID == appB && ev.RecordedAt.Equal(hour(6)) {
			return errors.New("insert refused")
		}
		return nil
	}

	require.True(t, runAt(store, cf, 11).Failed)

	assert.False(t, stored(store, appA, 7), "the run waits at hour 6")
}

// One app in every hour: the failed part is all there is of its hour.
func TestCatchUp_TheOnlyPartOfAnHourIsWaitedForADayToo(t *testing.T) {
	store := newFakeStore()
	cf := trafficFrom(-3, 40)
	for n := -3; n <= 40; n++ {
		one := 0 // appA up to hour 4, appB after it
		if n > 4 {
			one = 1
		}
		cf.rowsByStart[hour(n)] = cf.rowsByStart[hour(n)][one : one+1]
	}
	require.False(t, runAt(store, cf, 0).Failed)
	failHour(store, appA, 4)

	for n := 10; n < 34; n++ {
		require.True(t, runAt(store, cf, n).Failed)
		require.False(t, stored(store, appB, 5), "run at hour %d", n)
	}
	require.True(t, runAt(store, cf, 34).Failed)

	for n := 5; n <= 33; n++ {
		assert.True(t, stored(store, appB, n), "hour %d", n)
	}
	assert.False(t, stored(store, appA, 4))
}

func TestCatchUp_ADayAfterALongGapTheOtherAppIsUpToDate(t *testing.T) {
	store := newFakeStore()
	cf := trafficFrom(-3, 200)
	require.False(t, runAt(store, cf, 0).Failed)
	alwaysFails(store, errors.New("insert refused"))

	// 160 hours off: the hour the run first stops at is more than 7 days old
	// before the day is over.
	for n := 160; n < 184; n++ {
		require.True(t, runAt(store, cf, n).Failed)
		require.False(t, stored(store, appB, n-1), "the run at %d waits", n)
	}
	require.True(t, runAt(store, cf, 184).Failed)

	assert.True(t, stored(store, appB, 183))
}

// cutCF answers left queries and then none: the run's time is up.
type cutCF struct {
	*fakeCF
	left int
}

func (c *cutCF) QueryEgressWindow(ctx context.Context, dataset string, start, end time.Time) ([]cloudflare.EgressRow, error) {
	if c.left--; c.left < 0 {
		return nil, context.DeadlineExceeded
	}
	return c.fakeCF.QueryEgressWindow(ctx, dataset, start, end)
}

func (c *cutCF) QueryRequestWindow(ctx context.Context, dataset string, start, end time.Time) ([]cloudflare.RequestRow, error) {
	if c.left--; c.left < 0 {
		return nil, context.DeadlineExceeded
	}
	return c.fakeCF.QueryRequestWindow(ctx, dataset, start, end)
}

func TestCatchUp_ARunCutOffAfterTheDayDoesNotStartANewDay(t *testing.T) {
	store := newFakeStore()
	cf := trafficFrom(-3, 60)
	require.False(t, runAt(store, cf, 0).Failed)
	alwaysFails(store, errors.New("insert refused"))
	cutRun := func(n int) { runAt(store, &cutCF{fakeCF: cf, left: 30}, n) }

	for n := 10; n <= 34; n++ {
		cutRun(n)
	}
	require.False(t, stored(store, appB, 33), "the run a day later is cut off in the middle")
	for n := 35; n <= 46; n++ {
		cutRun(n)
	}

	assert.True(t, stored(store, appB, 45))
}

// A run that gets to the end forgets the wait: the next outage has a day of its
// own. failed is the hour the first outage fails at.
func TestCatchUp_AFinishedRunForgetsTheWait(t *testing.T) {
	for name, failed := range map[string]int{"a catch-up run": 4, "a normal run": 8} {
		t.Run(name, func(t *testing.T) {
			store := newFakeStore()
			cf := trafficFrom(-3, 50)
			require.False(t, runAt(store, cf, 0).Failed)
			failHour(store, appA, failed)
			require.True(t, runAt(store, cf, 10).Failed)
			store.insertErr = nil
			require.False(t, runAt(store, cf, 11).Failed)

			failHour(store, appA, 40)
			require.True(t, runAt(store, cf, 50).Failed)

			assert.False(t, stored(store, appB, 41), "the run stays at the hour")
		})
	}
}

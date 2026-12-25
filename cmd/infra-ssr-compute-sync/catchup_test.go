package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	cwtypes "github.com/aws/aws-sdk-go-v2/service/cloudwatch/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mirrorstack-ai/billing-engine/internal/account/catchup"
	"github.com/mirrorstack-ai/billing-engine/internal/shared/awslambdainv"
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

// hourlyQuerier answers like CloudWatch GetMetricData for a 3600 s period: one
// Complete result per query id, with a datapoint only for an hour that had
// invocations (see correlateResults).
type hourlyQuerier struct {
	// quietUntil: functions have no datapoint before this hour.
	quietUntil time.Time
	// partial answers PartialData for one function in the hour at the key.
	partial map[time.Time]string
	// failures fails that many calls for the hour at the key.
	failures map[time.Time]int
	// late adds that many invocations to the hour at the key, as a later
	// reading of an hour may.
	late  map[time.Time]float64
	asked [][2]time.Time
}

func (q *hourlyQuerier) GetMetricData(_ context.Context, queries []cwtypes.MetricDataQuery, start, end time.Time) ([]cwtypes.MetricDataResult, error) {
	q.asked = append(q.asked, [2]time.Time{start, end})
	if q.failures[start] > 0 {
		q.failures[start]--
		return nil, errors.New("throttled")
	}
	var out []cwtypes.MetricDataResult
	for _, query := range queries {
		res := cwtypes.MetricDataResult{Id: query.Id, StatusCode: cwtypes.StatusCodeComplete}
		name := aws.ToString(query.MetricStat.Metric.Dimensions[0].Value)
		if q.partial[start] == name {
			res.StatusCode = cwtypes.StatusCodePartialData
		}
		for t := start; t.Before(end); t = t.Add(time.Hour) {
			if t.Before(q.quietUntil) {
				continue
			}
			value := 1000.0 + q.late[t] // invocations
			if strings.HasPrefix(aws.ToString(query.Id), "d") {
				value = 5000 // ms
			}
			res.Timestamps = append(res.Timestamps, t)
			res.Values = append(res.Values, value)
		}
		out = append(out, res)
	}
	return out, nil
}

var (
	fnA = testFn("ms-apphost-a", 512)
	fnB = testFn("ms-apphost-b", 512)
)

// base is the top of the hour of the last run before each gap.
var base = time.Date(2026, 7, 12, 12, 0, 0, 0, time.UTC)

func hour(n int) time.Time { return base.Add(time.Duration(n) * time.Hour) }

// runAt is one scheduled run, 17 minutes after the top of hour n.
func runAt(store *fakeStore, q metricsQuerier, n int) ssrSyncResult {
	return runWith(store, q, n, fnA, fnB)
}

func runWith(store *fakeStore, q metricsQuerier, n int, fns ...awslambdainv.SSRFunction) ssrSyncResult {
	store.now = hour(n).Add(17 * time.Minute)
	lister := &fakeLister{fns: fns}
	return syncSSR(context.Background(), newSvc(store), lister, q, &storeBackedIdle{store: store}, history(store), store.now)
}

func requestsOf(store *fakeStore, fn awslambdainv.SSRFunction, n int) (float64, bool) {
	ev, ok := store.events[ssrEventID(ssrRequestCountMetric, fn.AppID, fn.Env, hour(n))]
	return ev.Value, ok
}

func stored(store *fakeStore, fn awslambdainv.SSRFunction, n int) bool {
	_, ok := requestsOf(store, fn, n)
	return ok
}

func TestCatchUp_StoresEveryHourOfATenHourGap(t *testing.T) {
	store := newFakeStore()
	// Both functions are idle until the sixth missing hour: the idle
	// pre-filter must not drop the hour they wake in.
	q := &hourlyQuerier{quietUntil: hour(5)}
	require.False(t, runAt(store, q, 0).Failed)

	res := runAt(store, q, 10)

	require.False(t, res.Failed, res.Err)
	for n := -3; n <= 9; n++ {
		got, ok := requestsOf(store, fnA, n)
		require.True(t, ok, "hour %d", n)
		assert.Equal(t, n >= 5, got > 0, "hour %d", n)
	}
}

func TestCatchUp_NextRunBeginsWithTheUnfinishedHour(t *testing.T) {
	for name, breakHour4 := range map[string]func(*hourlyQuerier){
		"batch error":  func(q *hourlyQuerier) { q.failures = map[time.Time]int{hour(4): 3} },
		"partial data": func(q *hourlyQuerier) { q.partial = map[time.Time]string{hour(4): fnA.FunctionName} },
	} {
		t.Run(name, func(t *testing.T) {
			store := newFakeStore()
			q := &hourlyQuerier{}
			require.False(t, runAt(store, q, 0).Failed)
			breakHour4(q)

			res := runAt(store, q, 10)

			require.True(t, res.Failed)
			assert.False(t, stored(store, fnA, 4))
			assert.False(t, stored(store, fnA, 5), "the run stops at the unfinished hour")

			q.partial = nil
			res = runAt(store, q, 11)

			require.False(t, res.Failed, res.Err)
			for n := 4; n <= 10; n++ {
				assert.True(t, stored(store, fnA, n), "hour %d", n)
				assert.True(t, stored(store, fnB, n), "hour %d", n)
			}
		})
	}
}

func TestCatchUp_GoesOnAfterADayAtOneHour(t *testing.T) {
	store := newFakeStore()
	q := &hourlyQuerier{}
	require.False(t, runAt(store, q, 0).Failed)
	q.partial = map[time.Time]string{hour(4): fnA.FunctionName}

	for n := 10; n < 34; n++ {
		require.True(t, runAt(store, q, n).Failed)
		require.True(t, stored(store, fnB, 4), "the other parts of the hour are stored")
		require.False(t, stored(store, fnB, 5), "run at hour %d", n)
	}
	res := runAt(store, q, 34)

	assert.True(t, res.Failed, "a run that leaves a part out ends with an error")
	for n := 5; n <= 33; n++ {
		assert.True(t, stored(store, fnA, n), "hour %d", n)
	}
	assert.False(t, stored(store, fnA, 4))
}

func TestCatchUp_ALongGapNeverPassesAnHourTheSourceDoesNotAnswer(t *testing.T) {
	store := newFakeStore()
	q := &hourlyQuerier{}
	require.False(t, runAt(store, q, 0).Failed)
	before := len(store.events)
	q.failures = map[time.Time]int{}
	for n := -1; n <= 5; n++ {
		q.failures[hour(n)] = catchup.Tries
	}

	require.True(t, runAt(store, q, 26).Failed)
	assert.Len(t, store.events, before, "nothing later is stored, so no hour is left behind")

	q.failures = nil
	require.False(t, runAt(store, q, 27).Failed)
	for n := -3; n <= 26; n++ {
		assert.True(t, stored(store, fnA, n), "hour %d", n)
	}
}

func TestCatchUp_ALongGapKeepsTheWaitForAFailedPart(t *testing.T) {
	store := newFakeStore()
	q := &hourlyQuerier{}
	require.False(t, runAt(store, q, 0).Failed)
	// fnA fails in the newest hour stored before the gap, and in a missed one.
	q.partial = map[time.Time]string{hour(-1): fnA.FunctionName, hour(4): fnA.FunctionName}

	require.True(t, runAt(store, q, 26).Failed)
	assert.True(t, stored(store, fnB, 4))
	assert.False(t, stored(store, fnB, 5), "the run waits at the missed hour")

	q.partial = nil
	require.False(t, runAt(store, q, 27).Failed)
	assert.True(t, stored(store, fnA, 4))
}

func TestCatchUp_AServedWaitDoesNotPassASourceThatStoppedAnswering(t *testing.T) {
	store := newFakeStore()
	q := &hourlyQuerier{}
	require.False(t, runAt(store, q, 0).Failed)
	q.partial = map[time.Time]string{hour(4): fnA.FunctionName}
	require.True(t, runAt(store, q, 10).Failed)
	q.failures = map[time.Time]int{}
	for n := 4; n <= 8; n++ {
		q.failures[hour(n)] = catchup.Tries
	}

	require.True(t, runAt(store, q, 34).Failed) // a day after hour 4 was first tried
	assert.False(t, stored(store, fnB, 9), "nothing of the hour: the run stays")

	q.failures, q.partial = nil, nil
	require.False(t, runAt(store, q, 35).Failed)
	for n := 4; n <= 33; n++ {
		assert.True(t, stored(store, fnA, n), "hour %d", n)
	}
}

func TestCatchUp_APassingFailureIsTriedAgainInTheSameRun(t *testing.T) {
	store := newFakeStore()
	q := &hourlyQuerier{}
	require.False(t, runAt(store, q, 0).Failed)
	q.failures = map[time.Time]int{hour(4): 2}

	res := runAt(store, q, 10)

	require.False(t, res.Failed, res.Err)
	assert.Zero(t, res.BatchErrors, "the handler returns an error for any batch error left")
	assert.True(t, stored(store, fnA, 9))
}

func TestCatchUp_WithoutAGapARunAsksForTheSameThreeHours(t *testing.T) {
	store := newFakeStore()
	q := &hourlyQuerier{}
	require.False(t, runAt(store, q, 0).Failed)

	for _, n := range []int{1, 3} {
		q.asked = nil
		require.False(t, runAt(store, q, n).Failed)
		assert.Equal(t, [][2]time.Time{{hour(n - 3), hour(n)}}, q.asked, "run at hour %d", n)
	}
}

func TestCatchUp_UnknownProgressStoresNothing(t *testing.T) {
	store := newFakeStore()
	h := history(store)
	h.err = errors.New("database is down")
	q := &hourlyQuerier{}

	res := syncSSR(context.Background(), newSvc(store), &fakeLister{fns: []awslambdainv.SSRFunction{fnA}}, q,
		&fakeIdle{}, h, hour(0))

	assert.True(t, res.Failed)
	assert.Empty(t, q.asked)
	assert.Empty(t, store.events)
}

// CloudWatch may give a higher number when an hour is read a second time. The
// store keeps the first one and refuses the second: the hour is stored.
func TestCatchUp_AHigherSecondReadingCountsAsStored(t *testing.T) {
	for name, run := range map[string]int{"without a gap": 1, "after a gap": 10} {
		t.Run(name, func(t *testing.T) {
			store := newFakeStore()
			q := &hourlyQuerier{}
			require.False(t, runAt(store, q, 0).Failed)
			q.late = map[time.Time]float64{hour(-1): 1000}

			res := runAt(store, q, run)

			require.False(t, res.Failed, res.Err)
			assert.Zero(t, res.RowErrors)
			assert.True(t, stored(store, fnA, run-1))
			got, _ := requestsOf(store, fnA, -1)
			assert.Equal(t, 1.0, got)
		})
	}
}

// A function that fails 3 or 4 hours before the run is waited for, also by the
// run after it, which finds rows the first one stored.
func TestCatchUp_TheLastHoursOfAGapKeepTheWait(t *testing.T) {
	for _, gap := range []int{5, 6, 26} {
		for _, back := range []int{3, 4} {
			t.Run(fmt.Sprintf("gap %d, %d hours back", gap, back), func(t *testing.T) {
				store := newFakeStore()
				q := &hourlyQuerier{}
				require.False(t, runAt(store, q, 0).Failed)
				failed := gap - back
				q.partial = map[time.Time]string{hour(failed): fnA.FunctionName}

				for _, run := range []int{gap, gap + 1} {
					require.True(t, runAt(store, q, run).Failed)
					require.False(t, stored(store, fnB, failed+1), "the run at %d stays", run)
				}
				q.partial = nil
				require.False(t, runAt(store, q, gap+2).Failed)
				assert.True(t, stored(store, fnA, failed))
			})
		}
	}
}

// The runs stop again right after the first one stopped. Its rows of the failed
// hour were stored an hour after it began, and are still not from before the gap.
func TestCatchUp_ARunDoesNotTakeItsOwnRowsForOldOnes(t *testing.T) {
	store := newFakeStore()
	q := &hourlyQuerier{}
	require.False(t, runAt(store, q, 0).Failed)
	q.partial = map[time.Time]string{hour(9): fnA.FunctionName}
	require.True(t, runAt(store, q, 10).Failed)

	require.True(t, runAt(store, q, 15).Failed)

	assert.False(t, stored(store, fnB, 10), "the run waits at hour 9")
}

// One function only: the failed part is all there is of its hour.
func TestCatchUp_TheOnlyPartOfAnHourIsWaitedForADayToo(t *testing.T) {
	store := newFakeStore()
	q := &hourlyQuerier{}
	require.False(t, runWith(store, q, 0, fnA).Failed)
	q.partial = map[time.Time]string{hour(4): fnA.FunctionName}

	for n := 10; n < 34; n++ {
		require.True(t, runWith(store, q, n, fnA).Failed)
		require.False(t, stored(store, fnA, 5), "run at hour %d", n)
	}
	require.True(t, runWith(store, q, 34, fnA).Failed)

	for n := 5; n <= 33; n++ {
		assert.True(t, stored(store, fnA, n), "hour %d", n)
	}
	assert.False(t, stored(store, fnA, 4))
}

// failingEveryHour answers PartialData for fn in every hour of [first, last].
func failingEveryHour(fn awslambdainv.SSRFunction, first, last int) map[time.Time]string {
	partial := map[time.Time]string{}
	for n := first; n <= last; n++ {
		partial[hour(n)] = fn.FunctionName
	}
	return partial
}

func TestCatchUp_ADayAfterALongGapTheOtherFunctionIsUpToDate(t *testing.T) {
	store := newFakeStore()
	q := &hourlyQuerier{}
	require.False(t, runAt(store, q, 0).Failed)
	q.partial = failingEveryHour(fnA, -3, 200)

	// 160 hours off: the hour the run first stops at is more than 7 days old
	// before the day is over.
	for n := 160; n < 184; n++ {
		require.True(t, runAt(store, q, n).Failed)
		require.False(t, stored(store, fnB, n-1), "the run at %d waits", n)
	}
	require.True(t, runAt(store, q, 184).Failed)

	assert.True(t, stored(store, fnB, 183))
}

// cutQuerier answers left calls and then none: the run's time is up.
type cutQuerier struct {
	*hourlyQuerier
	left int
}

func (c *cutQuerier) GetMetricData(ctx context.Context, queries []cwtypes.MetricDataQuery, start, end time.Time) ([]cwtypes.MetricDataResult, error) {
	if c.left--; c.left < 0 {
		return nil, context.DeadlineExceeded
	}
	return c.hourlyQuerier.GetMetricData(ctx, queries, start, end)
}

func TestCatchUp_ARunCutOffAfterTheDayDoesNotStartANewDay(t *testing.T) {
	store := newFakeStore()
	q := &hourlyQuerier{}
	require.False(t, runAt(store, q, 0).Failed)
	q.partial = failingEveryHour(fnA, -3, 60)
	cutRun := func(n int) { runAt(store, &cutQuerier{hourlyQuerier: q, left: 15}, n) }

	for n := 10; n <= 34; n++ {
		cutRun(n)
	}
	require.False(t, stored(store, fnB, 33), "the run a day later is cut off in the middle")
	for n := 35; n <= 46; n++ {
		cutRun(n)
	}

	assert.True(t, stored(store, fnB, 45))
}

// A run that gets to the end forgets the wait: the next outage has a day of its
// own. failed is the hour the first outage fails at.
func TestCatchUp_AFinishedRunForgetsTheWait(t *testing.T) {
	for name, failed := range map[string]int{"a catch-up run": 4, "a normal run": 8} {
		t.Run(name, func(t *testing.T) {
			store := newFakeStore()
			q := &hourlyQuerier{}
			require.False(t, runAt(store, q, 0).Failed)
			q.partial = map[time.Time]string{hour(failed): fnA.FunctionName}
			require.True(t, runAt(store, q, 10).Failed)
			q.partial = nil
			require.False(t, runAt(store, q, 11).Failed)

			q.partial = map[time.Time]string{hour(40): fnA.FunctionName}
			require.True(t, runAt(store, q, 50).Failed)

			assert.False(t, stored(store, fnB, 41), "the run stays at the hour")
		})
	}
}

// A normal run the source does not answer has not got to the end.
func TestCatchUp_ANormalRunWithoutAnAnswerKeepsTheWait(t *testing.T) {
	store := newFakeStore()
	q := &hourlyQuerier{}
	require.False(t, runAt(store, q, 0).Failed)
	q.partial = map[time.Time]string{hour(8): fnA.FunctionName}
	require.True(t, runAt(store, q, 10).Failed)
	q.failures = map[time.Time]int{hour(8): 1}
	require.Equal(t, 1, runAt(store, q, 11).BatchErrors, "a normal run")

	require.True(t, runAt(store, q, 15).Failed)

	assert.False(t, stored(store, fnB, 9), "the run stays at the hour")
}

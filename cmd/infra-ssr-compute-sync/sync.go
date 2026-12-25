package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	cwtypes "github.com/aws/aws-sdk-go-v2/service/cloudwatch/types"
	"github.com/google/uuid"

	"github.com/mirrorstack-ai/billing-engine/internal/account/catchup"
	"github.com/mirrorstack-ai/billing-engine/internal/account/usage"
	"github.com/mirrorstack-ai/billing-engine/internal/shared/awslambdainv"
)

// ssrGBSecondsMetric / ssrRequestCountMetric are the two reserved
// platform-infra metrics this puller records (migration 045, design doc
// §1/§4). RecordInfraUsage resolves their kind (both fixed in
// internal/account/usage/infra.go's platformInfraKind registry) + per-unit
// COGS from the seeded catalog.
const (
	ssrGBSecondsMetric    = "infra.compute.ssr.gb_seconds"
	ssrRequestCountMetric = "infra.compute.ssr.request.count"
)

// ssrLookbackHours mirrors infra-egress-sync's lookbackHours contract: each
// run sweeps at least the last N CLOSED hour windows (after the propagationLag
// margin), so an earlier partial failure is repaired and the deterministic
// event_id makes the overlap a no-op. After a longer gap a run goes back to
// the newest stored hour (package catchup).
//
// SAFE SCHEDULE INTERVAL: same constraint as egress — the EventBridge
// schedule MUST be <= ssrLookbackHours-1 hours (hourly, per the design doc's
// CDK snippet), kept in sync with the IaC.
const ssrLookbackHours = 3

// ssrMetrics are the metrics only this puller records.
var ssrMetrics = []string{ssrGBSecondsMetric, ssrRequestCountMetric}

// lambdaLister is the AWS Lambda inventory surface the sync job depends on.
// awslambdainv.Client satisfies this; tests use a fake.
type lambdaLister interface {
	ListSSRFunctions(ctx context.Context) ([]awslambdainv.SSRFunction, error)
}

// metricsQuerier is the CloudWatch GetMetricData surface the sync job
// depends on. awslambdainv.Client satisfies this; tests use a fake.
type metricsQuerier interface {
	GetMetricData(ctx context.Context, queries []cwtypes.MetricDataQuery, start, end time.Time) ([]cwtypes.MetricDataResult, error)
}

// ssrSyncResult tallies one sweep for logging / exit code.
type ssrSyncResult struct {
	Functions   int  // ms-apphost-* functions enumerated
	SkippedIdle int  // functions pre-filtered as confirmed-idle (design §8 MEDIUM)
	Batches     int  // GetMetricData calls attempted
	BatchErrors int  // batches that errored (isolated, non-fatal — design §8 MEDIUM)
	NotReady    int  // (function results) skipped this run: unknown id or StatusCode != Complete
	Windows     int  // closed hour windows swept
	Recorded    int  // events newly inserted
	Deduped     int  // events that hit ON CONFLICT (already recorded)
	RowErrors   int  // per-row RecordInfraUsage errors (logged, non-fatal)
	Refused     int  // of RowErrors, rows the database refuses for good
	Failed      bool // nothing could be read (inventory, stored hours), or a gap hour was not finished
	Err         error
}

// allWindowsConfirmedIdle reports whether EVERY window in this run's batch
// has its OWN immediately-preceding hour confirmed idle (a recorded
// request.count event with value == 0) for fn. This is a per-window check,
// not a single stale-hour check for the whole batch (design doc §8 MEDIUM;
// see the HIGH-severity fix this replaces): a function is only skipped for
// this run if NONE of its windows could possibly hold real activity, i.e.
// the hour immediately before window[0], AND the hour immediately before
// window[1] (which is window[0] itself), AND so on, were ALL confirmed idle.
//
// This matters because window[1]'s own preceding hour is window[0] — if
// window[0] hasn't been recorded yet (e.g. this is the very run that would
// first observe a resumption), WasIdle correctly returns "not confirmed
// idle" (not found defaults to not-idle), so the whole function stays
// eligible and every window — including the exact hour activity resumed in
// — is genuinely queried this run rather than silently dropped for the
// entire 3-window batch and permanently aging out of the lookback before any
// later run's (also single-hour) check could catch it.
//
// A WasIdle lookup error is treated the same conservative way as before:
// never let a lookup failure cause a function to be silently skipped.
func allWindowsConfirmedIdle(ctx context.Context, idle idleChecker, fn awslambdainv.SSRFunction, windows []hourWindow) bool {
	for _, w := range windows {
		priorEventID := ssrEventID(ssrRequestCountMetric, fn.AppID, fn.Env, w.start.Add(-time.Hour))
		idleYes, err := idle.WasIdle(ctx, priorEventID)
		if err != nil {
			slog.WarnContext(ctx, "ssr-compute-sync: idle pre-filter lookup failed, querying anyway",
				"function_name", fn.FunctionName, "error", err)
			return false
		}
		if !idleYes {
			return false
		}
	}
	return true
}

// syncSSR enumerates the ms-apphost-* Lambda fleet, pre-filters confirmed-
// idle functions, batches the rest into GetMetricData calls across the
// lookback's closed hour windows, and records BOTH SSR compute metrics per
// (function, window) via RecordInfraUsage with a deterministic event_id.
//
// Enumeration failure is FATAL (no inventory, nothing else can run — mirrors
// egress's CF-query-error policy). A single batch's GetMetricData error is
// NON-FATAL: it is logged + counted and the remaining batches still run
// (design doc §8 MEDIUM "fatal-whole-run doesn't scale with inventory" — the
// fix egress's smaller usage-bounded row set didn't need). A per-row
// RecordInfraUsage error is logged + counted, never aborts the batch.
//
// After a gap (the newest stored hour is older than the lookback) the run goes
// hour by hour from that hour: see catchUp.
func syncSSR(ctx context.Context, svc *usage.Service, lister lambdaLister, querier metricsQuerier, idle idleChecker, history catchup.History, at time.Time) ssrSyncResult {
	var res ssrSyncResult

	fns, err := lister.ListSSRFunctions(ctx)
	if err != nil {
		slog.ErrorContext(ctx, "ssr-compute-sync: ListSSRFunctions failed", "error", err)
		res.Failed = true
		res.Err = err
		return res
	}
	res.Functions = len(fns)

	windows := closedHourWindowsWithLag(at, ssrLookbackHours, propagationLag)
	if len(fns) == 0 || len(windows) == 0 {
		res.Windows = len(windows)
		return res
	}

	newest, err := history.NewestHour(ctx, ssrMetrics)
	if err != nil {
		// Reading the normal hours anyway would move the newest stored hour
		// past a gap, and the gap would never be read.
		slog.ErrorContext(ctx, "ssr-compute-sync: newest stored hour lookup failed", "error", err)
		res.Failed = true
		res.Err = err
		return res
	}
	end := windows[len(windows)-1].end
	from, gap := catchup.Start(end, ssrLookbackHours, newest)
	if gap {
		slog.WarnContext(ctx, "ssr-compute-sync: catching up after a gap", "from", from, "to", end)
		windows = closedHourWindowsWithLag(at, int(end.Sub(from)/time.Hour), propagationLag)
		res.Windows = len(windows)
		// No idle pre-filter here: it reads the hour before, which this run
		// has just written, and would skip the next hour for good.
		catchUp(ctx, svc, querier, fns, history, at, newest, windows, &res)
		return res
	}
	res.Windows = len(windows)

	eligible := make([]awslambdainv.SSRFunction, 0, len(fns))
	for _, fn := range fns {
		if allWindowsConfirmedIdle(ctx, idle, fn, windows) {
			res.SkippedIdle++
			continue
		}
		eligible = append(eligible, fn)
	}

	sweep(ctx, svc, querier, eligible, windows, &res)
	// The run got to the end only if the source answered all of it.
	if res.BatchErrors == 0 {
		catchup.ReachedEnd(ctx, history, ssrSync)
	}
	return res
}

// ssrSync names this sync's wait (catchup.History).
const ssrSync = "ssr-compute"

// catchUp records the hours of a gap, oldest first. An hour with a failure is
// tried again; its other parts are stored either way. If it still fails:
//
//   - a GetMetricData call failed: the run stops there, however long that
//     lasts, so that the next run begins with the same hour;
//   - CloudWatch answered and a function was not Complete or a row could not be
//     stored: the run stops there too, until catchup.MaxWait after the sync
//     began to wait. Then it logs the missing part, goes on, and does not wait
//     again in this run. The newest hour of before the gap is passed at once
//     (catchup.PassFailedPart).
//
// A run that gets to the last hour ends the wait.
//
// A run with an unfinished hour ends with an error.
func catchUp(ctx context.Context, svc *usage.Service, querier metricsQuerier, fns []awslambdainv.SSRFunction, history catchup.History, at, newest time.Time, windows []hourWindow, res *ssrSyncResult) {
	// Only the newest stored hour can hold rows from before this run. Ask before
	// the run stores rows of its own.
	first, err := history.FirstStored(ctx, ssrMetrics, newest)
	if err != nil {
		slog.ErrorContext(ctx, "ssr-compute-sync: newest stored hour lookup failed", "error", err)
		res.Failed = true
		res.Err = err
		return
	}
	onTime := catchup.StoredOnTime(newest, first)
	failures := func() int { return res.BatchErrors + res.NotReady + res.RowErrors - res.Refused }
	waited := false
	for _, w := range windows {
		done, answered := false, true
		batchErrors := res.BatchErrors
		for try := 0; try < catchup.Tries && !done; try++ {
			before, calls := failures(), res.BatchErrors
			sweep(ctx, svc, querier, fns, []hourWindow{w}, res)
			done = failures() == before
			answered = res.BatchErrors == calls
		}
		if done {
			// A batch that succeeded on a later try must not fail the run.
			res.BatchErrors = batchErrors
			continue
		}

		res.Failed = true
		if res.Err == nil {
			res.Err = fmt.Errorf("infra-ssr-compute-sync: hour %s is not complete", w.start.Format(time.RFC3339))
		}
		if !answered {
			slog.ErrorContext(ctx, "ssr-compute-sync: catch-up stops at an hour the source did not answer",
				"window_start", w.start, "error", res.Err)
			return
		}
		if !waited {
			pass, over, err := catchup.PassFailedPart(ctx, history, ssrSync, at, onTime && w.start.Equal(newest))
			if !pass {
				slog.ErrorContext(ctx, "ssr-compute-sync: catch-up stops at an unfinished hour",
					"window_start", w.start, "error", errors.Join(res.Err, err))
				return
			}
			waited = over
		}
		slog.ErrorContext(ctx, "ssr-compute-sync: usage MISSING: going on past an unfinished hour",
			"window_start", w.start, "window_end", w.end)
	}
	catchup.ReachedEnd(ctx, history, ssrSync)
}

// sweep reads windows for fns in batches and records what is Complete.
func sweep(ctx context.Context, svc *usage.Service, querier metricsQuerier, fns []awslambdainv.SSRFunction, windows []hourWindow, res *ssrSyncResult) {
	for _, batch := range batchFunctions(fns, ssrFunctionBatchSize) {
		res.Batches++
		rows, notReady, err := queryBatch(ctx, querier, batch, windows)
		res.NotReady += notReady
		if err != nil {
			// Per-batch isolation (design §8 MEDIUM): log + count, continue
			// with the remaining batches rather than aborting the whole run.
			// The deterministic event_id + next run's lookback re-sweep
			// backfill exactly this batch.
			res.BatchErrors++
			slog.ErrorContext(ctx, "ssr-compute-sync: GetMetricData batch failed, continuing with remaining batches",
				"batch_size", len(batch), "error", err)
			continue
		}

		for _, row := range rows {
			recordSSRWindow(ctx, svc, row, res)
		}
	}
}

// recordSSRWindow prices one (function, window) usage row into the two SSR
// compute metrics and records each independently via RecordInfraUsage. Both
// calls carry AppID (parsed function name) and leave ModuleID/OwnerUserID/
// OwnerOrgID zero: SSR compute is app-level, not attributable to a specific
// installed module — it resolves through the platform-infra sentinel and
// records as a lazy NULL-account event, identical to egress's own
// attribution story (design doc §2.4).
func recordSSRWindow(ctx context.Context, svc *usage.Service, row ssrWindowUsage, res *ssrSyncResult) {
	gbSeconds := (row.DurationMsSum / 1000.0) * (float64(row.Function.MemoryMB) / 1024.0)
	requestCountK := row.Invocations / 1000.0

	record := func(metric string, value float64) {
		resp, err := svc.RecordInfraUsage(ctx, usage.RecordInfraUsageRequest{
			EventID:    ssrEventID(metric, row.Function.AppID, row.Function.Env, row.WindowStart),
			AppID:      row.Function.AppID,
			Metric:     metric,
			Value:      value,
			RecordedAt: row.WindowStart,
		})
		if catchup.AlreadyStored(err) {
			// Stored before with another value: no try and no wait can change it.
			res.Deduped++
			slog.WarnContext(ctx, "ssr-compute-sync: already stored with another value, the first one stays",
				"function_name", row.Function.FunctionName, "metric", metric,
				"window_start", row.WindowStart, "value_now", value)
			return
		}
		if err != nil {
			res.RowErrors++
			if catchup.Refused(err) {
				res.Refused++
			}
			slog.ErrorContext(ctx, "ssr-compute-sync: record infra usage failed",
				"function_name", row.Function.FunctionName, "metric", metric,
				"window_start", row.WindowStart, "value", value, "error", err)
			return
		}
		if resp.Recorded {
			res.Recorded++
		} else {
			res.Deduped++
		}
	}

	record(ssrGBSecondsMetric, gbSeconds)
	record(ssrRequestCountMetric, requestCountK)
}

// ssrEventID is the DETERMINISTIC idempotency key for one (metric, app, env,
// window) SSR compute fact — the same UUIDv5 (SHA-1) scheme
// cmd/infra-egress-sync uses, extended with `env` (design doc §2.4) so the id
// stays well-formed once a second env value exists. Re-querying an
// already-ingested window produces the SAME id, and RecordInfraUsage's ON
// CONFLICT(event_id) DO NOTHING dedupes the re-run.
func ssrEventID(metric string, appID uuid.UUID, env string, windowStart time.Time) string {
	data := metric + ":" + appID.String() + ":" + env + ":" + windowStart.UTC().Format(time.RFC3339)
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte(data)).String()
}

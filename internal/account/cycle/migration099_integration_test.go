//go:build integration

package cycle_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/mirrorstack-ai/billing-engine/internal/account/cycle"
	"github.com/mirrorstack-ai/billing-engine/internal/account/usage"
	"github.com/mirrorstack-ai/billing-engine/internal/shared/testutil"
)

// Migration 099 (usage_aggregates.set_aside) against a real Postgres: the mark
// is stored, the money reader sums only what is billed, a correction made before
// the bill is final is billed, and a retired model bills at its own price.
func TestMigration099_ABadLineIsMarkedAndTheRestIsBilled(t *testing.T) {
	pool := testutil.NewTestDB(t)
	ctx := context.Background()
	svc := cycle.NewService(cycle.NewStore(pool), nil)
	acct, app, mod := seedAccount(t, pool), uuid.New(), uuid.New()

	seedMetricDef(t, pool, mod, "orders.placed", usage.KindSum, 50_000)
	seedMetricDef(t, pool, mod, "broken", usage.KindSum, 1_000)
	seedEvent(t, pool, acct, app, mod, "orders.placed", usage.KindSum, 4, "2026-06-02T00:00:00Z")
	seedEvent(t, pool, acct, app, mod, "broken", usage.KindSum, 1e300, "2026-06-02T00:00:00Z")

	const metric, model = "infra.ai.input.tokens", "anthropic.claude-sonnet-4-6"
	var lastPrice int64
	require.NoError(t, pool.QueryRow(ctx,
		`UPDATE ms_billing.metric_model_prices SET active = false
		  WHERE metric = $1 AND model = $2 RETURNING unit_price_micros`, metric, model).Scan(&lastPrice))
	_, err := pool.Exec(ctx,
		`INSERT INTO ms_billing.usage_events
		    (event_id, account_id, app_id, module_id, metric, kind, value, model, recorded_at)
		 VALUES ($1,$2,$3,$4,$5,'sum',10,$6,$7)`,
		uuid.NewString(), acct.String(), app.String(), sentinelModuleID, metric, model, "2026-06-02T00:00:00Z")
	require.NoError(t, err)

	rollup := func() (*cycle.RollupSummary, int64) {
		t.Helper()
		resp, err := svc.RollupPeriod(ctx, acct, mustTime(t, pStart), mustTime(t, pEnd))
		require.NoError(t, err)
		total, err := cycle.NewStore(pool).PeriodChargedTotal(ctx, acct, mustTime(t, pStart), mustTime(t, pEnd))
		require.NoError(t, err)
		require.Equal(t, resp.TotalChargedMicros, total)
		return resp, total
	}
	marked := func() (setAside bool, charged int64) {
		t.Helper()
		require.NoError(t, pool.QueryRow(ctx,
			`SELECT set_aside, charged_micros FROM ms_billing.usage_aggregates
			  WHERE account_id = $1 AND metric = 'broken'`, acct.String()).Scan(&setAside, &charged))
		return setAside, charged
	}

	resp, total := rollup()
	require.Equal(t, 1, resp.SetAsideLines)
	require.EqualValues(t, 4*50_000+10*lastPrice*12/10, total)
	setAside, charged := marked()
	require.True(t, setAside)
	require.Zero(t, charged)

	_, err = pool.Exec(ctx, `UPDATE ms_billing.usage_events SET value = 3 WHERE account_id = $1 AND metric = 'broken'`, acct.String())
	require.NoError(t, err)
	resp, corrected := rollup()
	require.Zero(t, resp.SetAsideLines)
	require.EqualValues(t, total+3_000, corrected)
	setAside, charged = marked()
	require.False(t, setAside)
	require.EqualValues(t, 3_000, charged)
}

// Once the period's bill is final a correction cannot reach it, so the line
// keeps its mark and its 0 instead of looking billed.
func TestMigration099_ACorrectionAfterTheBillKeepsTheMark(t *testing.T) {
	pool := testutil.NewTestDB(t)
	ctx := context.Background()
	store := cycle.NewStore(pool)
	svc := cycle.NewService(store, nil)
	start, end := mustTime(t, pStart), mustTime(t, pEnd)
	app, mod := uuid.New(), uuid.New()
	seedMetricDef(t, pool, mod, "broken", usage.KindSum, 1_000)

	for _, tc := range []struct {
		name   string
		status cycle.BillingRunStatus
		frozen bool
		kept   bool
	}{
		{"invoiced", cycle.RunStatusInvoiced, false, true},
		{"proposed", cycle.RunStatusProposed, false, true},
		{"failed after its amount was frozen", cycle.RunStatusFailed, true, true},
		{"failed before that", cycle.RunStatusFailed, false, false},
		{"skipped", cycle.RunStatusSkippedPrepaid, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			acct := seedAccount(t, pool)
			seedEvent(t, pool, acct, app, mod, "broken", usage.KindSum, 1e300, "2026-06-02T00:00:00Z")
			_, err := svc.RollupPeriod(ctx, acct, start, end)
			require.NoError(t, err)
			runID, _, _, _, err := store.InsertBillingRun(ctx, acct, start, end)
			require.NoError(t, err)
			if tc.frozen {
				installStandardPaymentMethod(t, pool, acct, "cus_set_aside_frozen")
				_, claim, err := store.FreezeBillingRunCharge(ctx, runID, cycle.FrozenBoundaryCharge{Cents: 137, WithBase: true})
				require.NoError(t, err)
				require.Equal(t, cycle.StripeRailClaimed, claim)
			}
			require.NoError(t, store.MarkBillingRun(ctx, runID, tc.status, "", 0))

			_, err = pool.Exec(ctx, `UPDATE ms_billing.usage_events SET value = 3 WHERE account_id = $1`, acct.String())
			require.NoError(t, err)
			_, err = svc.RollupPeriod(ctx, acct, start, end)
			require.NoError(t, err)

			var setAside bool
			var charged int64
			require.NoError(t, pool.QueryRow(ctx,
				`SELECT set_aside, charged_micros FROM ms_billing.usage_aggregates WHERE account_id = $1`,
				acct.String()).Scan(&setAside, &charged))
			require.Equal(t, tc.kept, setAside)
			if tc.kept {
				require.Zero(t, charged)
			} else {
				require.EqualValues(t, 3_000, charged)
			}
		})
	}
}

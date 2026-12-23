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
// is stored, the money reader sums only what is billed, a re-run after the bad
// event is corrected clears the mark, and a retired model bills at its own price.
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

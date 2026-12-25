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

// TestUsageUnitPriceMicros_MatchesDailyRun holds migration 100's SQL function to
// the price the daily run resolves: each case asks both, and both must give the
// stated number. The task GPU, model and platform prices are rows the
// migrations seed.
func TestUsageUnitPriceMicros_MatchesDailyRun(t *testing.T) {
	pool := testutil.NewTestDB(t)
	ctx := context.Background()
	store := cycle.NewStore(pool)

	module := uuid.New()
	platform := usage.PlatformInfraModuleID()

	const (
		gpu   = "infra.task.gpu.hours"
		aiIn  = "infra.ai.input.tokens"
		aiOut = "infra.ai.output.tokens"
		haiku = "anthropic.claude-haiku-5-5"
	)

	ownRow := func(owner uuid.UUID, metric string, price *int64) {
		_, err := pool.Exec(ctx, `
			INSERT INTO ms_billing.metric_definitions (module_id, metric, kind, unit_price_micros)
			VALUES ($1, $2, 'sum', $3)`, owner, metric, price)
		require.NoError(t, err)
	}
	versionRow := func(metric, version string, price int64) {
		_, err := pool.Exec(ctx, `
			INSERT INTO ms_billing.metric_version_prices (module_id, metric, module_version, unit_price_micros)
			VALUES ($1, $2, $3, $4)`, module, metric, version, price)
		require.NoError(t, err)
	}
	price := int64(100)
	sentinelOnly := int64(7)

	ownRow(module, "orders.created", &price)
	ownRow(module, "infra.request.count", nil) // the platform row does price it
	ownRow(platform, "reports.built", &sentinelOnly)
	versionRow("orders.created", "2.0.0", 250)
	versionRow(aiIn, "3.0.0", 42)
	versionRow(gpu, "3.0.0", 5) // never read: a GPU line has only its model price
	retired, err := pool.Exec(ctx,
		`UPDATE ms_billing.metric_model_prices SET active = false WHERE metric = $1 AND model = $2`, aiOut, haiku)
	require.NoError(t, err)
	require.EqualValues(t, 1, retired.RowsAffected())

	for _, tc := range []struct {
		name                   string
		metric, model, version string
		want                   int64
	}{
		{"GPU model with a price", gpu, usage.TaskGPUModelG5GXlarge, "3.0.0", 566900},
		{"version price", "orders.created", "", "2.0.0", 250},
		{"model price", aiIn, haiku, "9.9.9", 100},
		{"retired model", aiOut, haiku, "", 500},
		{"own price", "orders.created", "", "9.9.9", 100},
		{"own row without a price", "infra.request.count", "", "", 0},
		{"platform price", "infra.egress.api.bytes", "", "", 122406},
		{"unknown metric", "reports.built", "", "", 0},
		{"version price wins over model price", aiIn, haiku, "3.0.0", 42},
	} {
		t.Run(tc.name, func(t *testing.T) {
			daily, _, err := store.MetricPriceMicros(ctx, module, tc.metric, tc.model, tc.version)
			require.NoError(t, err)
			require.Equal(t, tc.want, daily, "daily run")

			var got int64
			require.NoError(t, pool.QueryRow(ctx,
				`SELECT ms_billing.usage_unit_price_micros($1, $2, $3, $4)`,
				module, tc.metric, tc.model, tc.version).Scan(&got))
			require.Equal(t, tc.want, got, "SQL function")
		})
	}
}

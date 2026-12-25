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

// billing-engine#219 on the real query: the publish call, then the daily run of
// a closed month again. 10 vCPU-hours at the seeded price charge 485,400.
func TestClosedMonthKeepsItsPrice(t *testing.T) {
	ctx := context.Background()
	pool := testutil.NewTestDB(t)
	acct, app, paid, free := seedAccount(t, pool), uuid.New(), uuid.New(), uuid.New()
	absorb := func(mod uuid.UUID, all bool) {
		_, err := usage.NewService(usage.NewStore(pool)).SetInfraPriceOverrides(ctx,
			usage.SetInfraPriceOverridesRequest{ModuleID: mod, AbsorbAll: all})
		require.NoError(t, err)
	}
	// run adds 10 hours to each line, runs the month and returns each charge.
	run := func() map[string]int64 {
		for _, mod := range []uuid.UUID{paid, free} {
			for _, version := range []string{"", "1.0.0"} {
				_, err := pool.Exec(ctx, `INSERT INTO ms_billing.usage_events
					(event_id, account_id, app_id, module_id, metric, kind, value, recorded_at, module_version)
					VALUES ($1,$2,$3,$4,'infra.task.vcpu.hours','sum',10,'2026-06-05T00:00:00Z',NULLIF($5,''))`,
					uuid.NewString(), acct.String(), app.String(), mod.String(), version)
				require.NoError(t, err)
			}
		}
		sum, err := cycle.NewService(cycle.NewStore(pool), nil).RollupPeriod(ctx, acct, periodStart, periodEnd)
		require.NoError(t, err)
		charged := map[string]int64{}
		for _, a := range sum.Aggregates {
			name := map[uuid.UUID]string{paid: "paid", free: "free"}[a.ModuleID]
			charged[name+a.ModuleVersion] = a.ChargedMicros
		}
		return charged
	}

	absorb(free, true)
	require.Equal(t, map[string]int64{"paid": 485_400, "paid1.0.0": 485_400, "free": 0, "free1.0.0": 0}, run())
	absorb(paid, true)
	absorb(free, false)
	require.Equal(t, map[string]int64{"paid": 970_800, "paid1.0.0": 970_800, "free": 0, "free1.0.0": 0}, run())

	// A line set aside (migration 099, billing-engine#419) has no real price
	// yet, so it takes the live one. Without 099 the column is added here.
	_, err := pool.Exec(ctx, `ALTER TABLE ms_billing.usage_aggregates
		ADD COLUMN IF NOT EXISTS set_aside BOOLEAN NOT NULL DEFAULT false`)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `UPDATE ms_billing.usage_aggregates SET set_aside = true WHERE module_version = ''`)
	require.NoError(t, err)
	require.Equal(t, map[string]int64{"paid": 0, "paid1.0.0": 1_456_200, "free": 1_456_200, "free1.0.0": 0}, run())
}

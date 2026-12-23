//go:build integration

package cycle_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/mirrorstack-ai/billing-engine/internal/account/cycle"
	"github.com/mirrorstack-ai/billing-engine/internal/account/usage"
	"github.com/mirrorstack-ai/billing-engine/internal/shared/testutil"
)

// The infra price of a module version (migration 100), from the publish call
// api-platform makes (SetInfraPriceOverrides, its syncMetricCatalogTo) to the
// daily run (RollupPeriod), on real Postgres with the seeded platform prices.

// A module's task CPU: api-platform's task plane stamps it with the module and
// the version that ran (internal/taskplane/workers.go). Seeded at 40,450
// micro-dollars per vCPU-hour, so 10 hours charge 10 x 40,450 x 12/10 = 485,400.
const vcpuHours = "infra.task.vcpu.hours"

type infraPriceEnv struct {
	t              *testing.T
	pool           *pgxpool.Pool
	acct, app, mod uuid.UUID
}

func newInfraPriceEnv(t *testing.T, pool *pgxpool.Pool) *infraPriceEnv {
	return &infraPriceEnv{t: t, pool: pool, acct: seedAccount(t, pool), app: uuid.New(), mod: uuid.New()}
}

func (e *infraPriceEnv) publish(version string, absorb bool, own ...usage.InfraPriceOverride) {
	e.t.Helper()
	_, err := usage.NewService(usage.NewStore(e.pool)).SetInfraPriceOverrides(context.Background(),
		usage.SetInfraPriceOverridesRequest{ModuleID: e.mod, ModuleVersion: version, AbsorbAll: absorb, Overrides: own})
	require.NoError(e.t, err)
}

func (e *infraPriceEnv) use(version string) {
	e.t.Helper()
	seedEventVersion(e.t, e.pool, e.acct, e.app, e.mod, vcpuHours, usage.KindSum, 10, "2026-06-10T00:00:00Z", version)
}

// charged runs the daily run over the closed month and returns what it charges.
func (e *infraPriceEnv) charged() int64 {
	e.t.Helper()
	sum, err := cycle.NewService(cycle.NewStore(e.pool), nil).RollupPeriod(
		context.Background(), e.acct, mustTime(e.t, pStart), mustTime(e.t, pEnd))
	require.NoError(e.t, err)
	return sum.TotalChargedMicros
}

func TestInfraVersionPrice_ClosedMonthKeepsItsAmountAfterAPublish(t *testing.T) {
	pool := testutil.NewTestDB(t)
	own := func(micros int64) usage.InfraPriceOverride {
		return usage.InfraPriceOverride{Metric: vcpuHours, UnitPriceMicros: micros}
	}
	for name, tc := range map[string]struct {
		first, next func(e *infraPriceEnv)
		want        int64
	}{
		"platform price, then absorbed": {
			func(e *infraPriceEnv) { e.publish("1.0.0", false) },
			func(e *infraPriceEnv) { e.publish("1.1.0", true) }, 485_400},
		"own price, then a higher one": {
			func(e *infraPriceEnv) { e.publish("1.0.0", false, own(30_000)) },
			func(e *infraPriceEnv) { e.publish("1.1.0", false, own(90_000)) }, 360_000},
		"absorbed, then the platform price": {
			func(e *infraPriceEnv) { e.publish("1.0.0", true) },
			func(e *infraPriceEnv) { e.publish("1.1.0", false) }, 0},
		"recorded before versions were stored": {
			func(e *infraPriceEnv) { e.publish("", false, own(30_000)) },
			func(e *infraPriceEnv) { e.publish("1.1.0", true) }, 360_000},
	} {
		t.Run(name, func(t *testing.T) {
			e := newInfraPriceEnv(t, pool)
			tc.first(e)
			e.use("1.0.0")
			require.Equal(t, tc.want, e.charged(), "the month as it closed")
			tc.next(e)
			require.Equal(t, tc.want, e.charged(), "the same month, run again after the publish")
		})
	}
}

func TestInfraVersionPrice_NewVersionBillsItsOwnPrice(t *testing.T) {
	e := newInfraPriceEnv(t, testutil.NewTestDB(t))
	e.publish("1.0.0", true)
	e.publish("1.1.0", false, usage.InfraPriceOverride{Metric: vcpuHours, UnitPriceMicros: 50_000})
	e.use("1.0.0")
	e.use("1.1.0")
	require.EqualValues(t, 600_000, e.charged(), "0 for 1.0.0, 10 x 50,000 x 12/10 for 1.1.0")
}

// A version may be recorded again until it is released (api-platform's
// PublishVersion upserts it while it has no deploy); a released one may not.
func TestInfraVersionPrice_FixedFromTheFirstUse(t *testing.T) {
	e := newInfraPriceEnv(t, testutil.NewTestDB(t))
	e.publish("1.0.0", true)
	e.publish("1.0.0", false)
	e.use("1.0.0")
	require.EqualValues(t, 485_400, e.charged(), "the last recording before release counts")
	e.publish("1.0.0", true)
	require.EqualValues(t, 485_400, e.charged(), "after the first use it is fixed")
}

func TestInfraVersionPrice_PlatformPriceChangeStillReachesAVersionWithoutItsOwn(t *testing.T) {
	e := newInfraPriceEnv(t, testutil.NewTestDB(t))
	e.publish("1.0.0", false)
	e.use("1.0.0")
	e.publish("1.1.0", true)
	_, err := e.pool.Exec(context.Background(),
		`UPDATE ms_billing.metric_definitions SET unit_price_micros = 50_000 WHERE module_id = $1 AND metric = $2`,
		usage.PlatformInfraModuleID().String(), vcpuHours)
	require.NoError(t, err)
	require.EqualValues(t, 600_000, e.charged())
}

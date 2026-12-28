//go:build integration

package usage_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/mirrorstack-ai/billing-engine/internal/account/db"
	"github.com/mirrorstack-ai/billing-engine/internal/account/usage"
	"github.com/mirrorstack-ai/billing-engine/internal/shared/testutil"
)

// TestPlanModuleQueries_Integration_RankInsideEachApp runs every query of
// plan_modules.sql over one account with four apps on three plans. All apps are
// past their creation grace; three of them got more modules on 19 June, which
// are still inside their own grace on 20 June. A second account must not show.
//
// Every app was created with one module more than listed, uninstalled since, and
// no query may count it. A module the grace check has settled is never picked
// for a charge again.
func TestPlanModuleQueries_Integration_RankInsideEachApp(t *testing.T) {
	pool := testutil.NewTestDB(t)
	ctx := context.Background()
	q := db.New(pool)

	now := time.Date(2026, 6, 20, 0, 0, 0, 0, time.UTC)
	later := now.Add(-24 * time.Hour)

	// Timers are written by the query RegisterApp and SyncAppModules use, with
	// the grace they give it (usage.GraceExpiry).
	seed := func(acct uuid.UUID, plan usage.Plan, createdAt time.Time, coCreated, added int32) string {
		t.Helper()
		app := uuid.NewString()
		_, err := pool.Exec(ctx, `
			INSERT INTO ms_billing.apps
				(app_id, account_id, module_count, created_module_count, created_at, plan, created_plan)
			VALUES ($1, $2, $3, $4, $5, $6, $6)`,
			app, acct.String(), coCreated+added, coCreated, createdAt, string(plan))
		require.NoError(t, err)
		install := func(at time.Time, count int32) {
			t.Helper()
			require.NoError(t, q.InsertModuleOverageTimers(ctx, db.InsertModuleOverageTimersParams{
				AccountID: acct.String(), AppID: app,
				InstalledAt: at, GraceExpiresAt: usage.GraceExpiry(at), Count: count,
			}))
		}
		install(createdAt, coCreated+1)
		require.NoError(t, q.SoftRemoveNewestModuleTimers(ctx, db.SoftRemoveNewestModuleTimersParams{
			AppID: app, RemovedAt: later, LimitCount: 1,
		}))
		install(later, added)
		return app
	}
	day := func(d int) time.Time { return time.Date(2026, 6, d, 0, 0, 0, 0, time.UTC) }

	acct := appSeedAccount(t, pool)
	business := seed(acct, usage.PlanBusiness, day(1), 12, 18)
	pro := seed(acct, usage.PlanPro, day(2), 8, 3)
	free := seed(acct, usage.PlanFree, day(3), 3, 2)
	freeFull := seed(acct, usage.PlanFree, day(4), 5, 0)
	seed(appSeedAccount(t, pool), usage.PlanFree, day(1), 6, 0)

	// afterGraceCheck reads as if every module were settled, then takes that back.
	afterGraceCheck := func(t *testing.T, read func(*db.Queries)) {
		t.Helper()
		tx, err := pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { require.NoError(t, tx.Rollback(ctx)) }()
		_, err = tx.Exec(ctx, `UPDATE ms_billing.app_module_overage_timers SET grace_resolved = true`)
		require.NoError(t, err)
		read(q.WithTx(tx))
	}

	// Live now: Pro has 11 (one over), both Free apps 5 (one over), Business 30.
	t.Run("LiveModuleTimerCountsByApp", func(t *testing.T) {
		live, err := q.LiveModuleTimerCountsByApp(ctx, acct.String())
		require.NoError(t, err)
		apps := make([]usage.AppModules, 0, len(live))
		for _, row := range live {
			apps = append(apps, usage.AppModules{Plan: usage.Plan(row.Plan), Count: int(row.LiveCount)})
		}
		require.ElementsMatch(t, []usage.AppModules{
			{Plan: usage.PlanBusiness, Count: 30},
			{Plan: usage.PlanPro, Count: 11},
			{Plan: usage.PlanFree, Count: 5},
			{Plan: usage.PlanFree, Count: 5},
		}, apps)
		require.Equal(t, int64(15_000_000), usage.ExtraModulesMicros(apps...))
	})

	// The modules of 19 June are inside their grace when the period opens.
	t.Run("OngoingModuleTimerCountsByApp", func(t *testing.T) {
		ongoing, err := q.OngoingModuleTimerCountsByApp(ctx, db.OngoingModuleTimerCountsByAppParams{
			AccountID: acct.String(), PeriodEnd: now,
		})
		require.NoError(t, err)
		byApp := map[string]int64{}
		for _, row := range ongoing {
			byApp[row.AppID] = row.OngoingCount
		}
		require.Equal(t, map[string]int64{business: 12, pro: 8, free: 3, freeFull: 5}, byApp)
	})

	// The newest module of an app ranks behind that app's other modules only.
	t.Run("LiveModuleTimerRankInApp", func(t *testing.T) {
		for app, want := range map[string]int64{pro: 10, free: 4} {
			var id string
			var installedAt time.Time
			require.NoError(t, pool.QueryRow(ctx, `
				SELECT id, installed_at FROM ms_billing.app_module_overage_timers
				WHERE app_id = $1 ORDER BY installed_at DESC, id DESC LIMIT 1`, app).Scan(&id, &installedAt))
			rank, err := q.LiveModuleTimerRankInApp(ctx, db.LiveModuleTimerRankInAppParams{
				AccountID: acct.String(), AppID: app, InstalledAt: installedAt, TimerID: id,
			})
			require.NoError(t, err)
			require.Equal(t, want, rank)
		}
	})

	// Of the modules added on 19 June one is over on Pro, one on Free, and none
	// on Business. The app created with its extra module is not an add-on.
	t.Run("PendingAddonModuleChargesByPlan", func(t *testing.T) {
		plans, included := usage.ModuleAllowanceColumns()
		params := db.PendingAddonModuleChargesByPlanParams{
			AccountID: acct.String(), Plans: plans, ModulesIncluded: included, Now: now,
		}
		pending, err := q.PendingAddonModuleChargesByPlan(ctx, params)
		require.NoError(t, err)
		addons := map[string]int64{}
		for _, row := range pending {
			addons[row.AppID] = row.AddonCount
			require.True(t, usage.GraceExpiry(later).Equal(row.ChargeEta))
		}
		require.Equal(t, map[string]int64{pro: 1, free: 1}, addons)
		afterGraceCheck(t, func(q *db.Queries) {
			settled, err := q.PendingAddonModuleChargesByPlan(ctx, params)
			require.NoError(t, err)
			require.Empty(t, settled)
		})
	})

	// Created with 8 on Pro none is over; created with 5 on Free one is.
	t.Run("CoCreatedOverModuleTimersInApp", func(t *testing.T) {
		over := func(q *db.Queries, app string, createdAt time.Time, plan usage.Plan) int {
			ids, err := q.CoCreatedOverModuleTimersInApp(ctx, db.CoCreatedOverModuleTimersInAppParams{
				AccountID: acct.String(), AppID: app, CreatedAt: createdAt,
				IncludedModules: int32(usage.ModulesIncludedCutoff(plan)), //nolint:gosec // at most MaxInt32
			})
			require.NoError(t, err)
			return len(ids)
		}
		require.Equal(t, 0, over(q, pro, day(2), usage.PlanPro))
		require.Equal(t, 1, over(q, freeFull, day(4), usage.PlanFree))
		afterGraceCheck(t, func(q *db.Queries) {
			require.Equal(t, 0, over(q, freeFull, day(4), usage.PlanFree))
		})
	})

	// The same set, until the charge of that one module is started on its own.
	t.Run("CoCreatedOverModuleTimersInAppForAttempt", func(t *testing.T) {
		over := func(q *db.Queries) []string {
			ids, err := q.CoCreatedOverModuleTimersInAppForAttempt(ctx, db.CoCreatedOverModuleTimersInAppForAttemptParams{
				AccountID: acct.String(), AppID: freeFull, CreatedAt: day(4),
				IncludedModules: int32(usage.ModulesIncludedCutoff(usage.PlanFree)), //nolint:gosec // at most MaxInt32
			})
			require.NoError(t, err)
			return ids
		}
		before := over(q)
		require.Len(t, before, 1)
		afterGraceCheck(t, func(q *db.Queries) { require.Empty(t, over(q)) })
		tag, err := pool.Exec(ctx, `
			UPDATE ms_billing.app_module_overage_timers timer
			SET charge_attempted_at = $2,
			    charge_funding_account_id = funding.funding_account_id,
			    charge_funding_generation = funding.generation
			FROM ms_billing.account_funding_authorizations funding
			WHERE timer.id = $1
			  AND funding.account_id = timer.account_id`, before[0], now)
		require.NoError(t, err)
		require.Equal(t, int64(1), tag.RowsAffected())
		require.Empty(t, over(q))
	})
}

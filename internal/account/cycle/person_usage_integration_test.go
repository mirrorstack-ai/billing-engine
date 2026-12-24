//go:build integration

package cycle_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/mirrorstack-ai/billing-engine/internal/account/cycle"
	"github.com/mirrorstack-ai/billing-engine/internal/account/usage"
	"github.com/mirrorstack-ai/billing-engine/internal/shared/testutil"
)

// Usage stored before a person's first card is on their first bill, once. An
// organization's app, usage recorded before an app moved to the person, and
// usage older than the month before the open one stay where they are.
func TestSweepUnownedPersonUsage_BillsEarlierUsageOnTheFirstBill(t *testing.T) {
	pool := testutil.NewTestDB(t)
	store := cycle.NewStore(pool)
	ctx := context.Background()

	accountID, newcomer, longAway := seedAccount(t, pool), seedAccount(t, pool), seedAccount(t, pool)
	_, err := pool.Exec(ctx, `UPDATE ms_billing.accounts SET activated_at = $3 WHERE id IN ($1, $2)`,
		accountID.String(), longAway.String(), mustTime(t, "2026-07-06T12:00:00Z"))
	require.NoError(t, err)

	moduleID, orgID := uuid.New(), uuid.New()
	ownApp, movedApp, orgApp, newcomersApp := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	longAwaysApp := uuid.New()
	seedMetricDef(t, pool, moduleID, "orders.placed", usage.KindCount, 1_000)
	for app, roster := range map[uuid.UUID][2]any{
		ownApp:       {accountID.String(), nil},
		movedApp:     {accountID.String(), nil},
		orgApp:       {nil, orgID.String()},
		newcomersApp: {newcomer.String(), nil}, // no card yet
		longAwaysApp: {longAway.String(), nil}, // only old usage
	} {
		_, err = pool.Exec(ctx, `
			INSERT INTO ms_billing.apps (app_id, account_id, owner_org_id, module_count, created_module_count, created_at)
			VALUES ($1, $2, $3, 0, 0, $4)`, app.String(), roster[0], roster[1], mustTime(t, "2026-06-01T00:00:00Z"))
		require.NoError(t, err)
	}
	_, err = pool.Exec(ctx, `
		INSERT INTO ms_billing.app_transfer_events
		    (request_id, app_id, from_account, to_account, mode, at, open_period_start, open_period_end, recurring_from)
		VALUES ($1, $2, $3, $4, 'keep', $5, $6, $7, $7)`,
		uuid.NewString(), movedApp.String(), uuid.NewString(), accountID.String(),
		mustTime(t, "2026-06-20T00:00:00Z"), mustTime(t, "2026-06-06T00:00:00Z"), mustTime(t, "2026-07-06T00:00:00Z"))
	require.NoError(t, err)

	events := []struct {
		id    string
		app   uuid.UUID
		value int
		at    string
	}{
		{"before-the-card", ownApp, 3, "2026-06-10T08:00:00Z"},
		{"after-the-card", ownApp, 4, "2026-07-10T08:00:00Z"},
		// The limit is the start of the month before the open one: 6 June.
		{"at-the-limit", ownApp, 7, "2026-06-06T00:00:00Z"},
		{"past-the-limit", ownApp, 1000, "2026-06-05T23:00:00Z"},
		{"long-ago", longAwaysApp, 2000, "2026-01-10T08:00:00Z"},
		{"before-the-move", movedApp, 100, "2026-06-15T08:00:00Z"},
		{"after-the-move", movedApp, 5, "2026-06-25T08:00:00Z"},
		{"organization", orgApp, 200, "2026-07-10T08:00:00Z"},
		{"no-card-yet", newcomersApp, 300, "2026-07-10T08:00:00Z"},
	}
	for _, e := range events {
		_, err = pool.Exec(ctx, `
			INSERT INTO ms_billing.usage_events (event_id, account_id, app_id, module_id, metric, kind, value, recorded_at)
			VALUES ($1, NULL, $2, $3, 'orders.placed', 'count', $4, $5)`,
			e.id, e.app.String(), moduleID.String(), e.value, mustTime(t, e.at))
		require.NoError(t, err)
	}

	now := mustTime(t, "2026-07-20T12:00:00Z")
	svc := cycle.NewService(store, nil).WithNow(func() time.Time { return now })
	summary, err := svc.SweepUnownedPersonUsage(ctx)
	require.NoError(t, err)
	require.Equal(t, &cycle.PersonUsageSweepSummary{People: 1, RepointedEvents: 4}, summary,
		"the account with only old usage is not listed")

	summary, err = svc.SweepUnownedPersonUsage(ctx)
	require.NoError(t, err)
	require.Zero(t, summary.RepointedEvents, "nothing is moved twice")

	billed := func(start, end string) float64 {
		_, err := svc.RollupPeriod(ctx, accountID, mustTime(t, start), mustTime(t, end))
		require.NoError(t, err)
		var quantity float64
		require.NoError(t, pool.QueryRow(ctx, `
			SELECT COALESCE(SUM(a.billable_quantity), 0)::float8
			FROM ms_billing.usage_aggregates a
			JOIN ms_billing.billing_periods p ON p.id = a.period_id
			WHERE a.account_id = $1 AND p.period_start = $2`,
			accountID.String(), mustTime(t, start)).Scan(&quantity))
		return quantity
	}
	require.Zero(t, billed("2026-06-06T00:00:00Z", "2026-07-06T00:00:00Z"), "no earlier period changes")
	require.InDelta(t, 19, billed("2026-07-06T00:00:00Z", "2026-08-06T00:00:00Z"), 0, "the first bill")

	var unowned int
	require.NoError(t, pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM ms_billing.usage_events
		WHERE account_id IS NULL AND event_id IN
		    ('past-the-limit', 'long-ago', 'before-the-move', 'organization', 'no-card-yet')`).Scan(&unowned))
	require.Equal(t, 5, unowned)
}

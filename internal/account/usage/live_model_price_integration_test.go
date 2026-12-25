//go:build integration

package usage_test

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

// TestLiveBill_ModelPricesEqualTheDailyRun reads one app's bill and the account's
// agent line before and after the daily run: every AI amount is the same, and on
// every platform line the unit price with the fee times the quantity is the amount.
//
// The events have the shape api-platform sends (origin/main,
// internal/agent/handler/ai_meter.go recordAI): the model ids of
// internal/agent/models.go, thousands of tokens, no module for its own agent, and
// no app for a console turn.
func TestLiveBill_ModelPricesEqualTheDailyRun(t *testing.T) {
	const (
		sonnet = "anthropic.claude-sonnet-5-5"
		haiku  = "anthropic.claude-haiku-5-5"
	)
	pool := testutil.NewTestDB(t)
	ctx := context.Background()
	accountID, ownerID := keyedIntegrationAccount(t, pool, time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC))
	appID, moduleID := uuid.New(), uuid.New()
	now := time.Date(2026, 8, 20, 12, 0, 0, 0, time.UTC)
	svc := usage.NewService(usage.NewStore(pool)).WithNow(func() time.Time { return now })

	// The module pays its infrastructure itself. The daily run still bills AI
	// tokens at the model's own price (cycle.MetricPriceMicros).
	_, err := svc.SetInfraPriceOverrides(ctx, usage.SetInfraPriceOverridesRequest{ModuleID: moduleID, AbsorbAll: true})
	require.NoError(t, err)

	for _, e := range []struct {
		app, module   uuid.UUID
		metric, model string
		thousands     float64
	}{
		{appID, uuid.Nil, "infra.ai.input.tokens", sonnet, 3.5},
		{appID, uuid.Nil, "infra.ai.input.tokens", haiku, 8},
		{appID, uuid.Nil, "infra.ai.output.tokens", sonnet, 1.25},
		{appID, moduleID, "infra.ai.output.tokens", sonnet, 2},
		{uuid.Nil, uuid.Nil, "infra.ai.output.tokens", sonnet, 0.5},
		{uuid.Nil, uuid.Nil, "infra.ai.output.tokens", haiku, 4},
	} {
		recorded, recordErr := svc.RecordInfraUsage(ctx, usage.RecordInfraUsageRequest{
			EventID: uuid.NewString(), AppID: e.app, ModuleID: e.module, OwnerUserID: ownerID,
			Metric: e.metric, Model: e.model, Value: e.thousands, RecordedAt: now.Add(-time.Hour),
		})
		require.NoError(t, recordErr)
		require.True(t, recorded.Recorded)
	}

	read := func(when string) *usage.GetAppBillResponse {
		t.Helper()
		bill, billErr := svc.GetAppBill(ctx, usage.GetAppBillRequest{OwnerUserID: ownerID, AppID: appID})
		require.NoError(t, billErr)
		// Migration 092, per 1k tokens: Sonnet 2000 in and 10000 out, Haiku 100 in.
		in, ok := findInfraLine(bill.InfraLines, "infra.ai.input.tokens")
		require.True(t, ok)
		require.EqualValues(t, 9_360, in.ChargedMicros, "%s: (3.5 x 2000 + 8 x 100) x 1.2", when)
		out, ok := findInfraLine(bill.InfraLines, "infra.ai.output.tokens")
		require.True(t, ok)
		require.EqualValues(t, 15_000, out.ChargedMicros, "%s: 1.25 x 10000 x 1.2", when)
		require.InDelta(t, 12_000, out.CustomerUnitPriceMicros, 1e-6, "%s: the Sonnet price with the fee", when)
		for _, l := range bill.InfraLines {
			require.InDelta(t, float64(l.ChargedMicros), l.CustomerUnitPriceMicros*l.BillableQuantity, 1, "%s: %s", when, l.Metric)
		}

		require.Len(t, bill.ModuleInfraLines, 1, when)
		mod := bill.ModuleInfraLines[0]
		require.EqualValues(t, 24_000, mod.ChargedMicros, "%s: 2 x 10000 x 1.2", when)
		require.InDelta(t, 12_000, mod.CustomerUnitPriceMicros, 1e-6, when)
		require.Nil(t, mod.ModuleUnitPriceMicros, "%s: the module's own price did not bill this line", when)
		require.Equal(t, usage.PriceSourceDefault, mod.PriceSource, when)

		require.EqualValues(t, 48_360, bill.InfraTotalMicros, when)

		account, accountErr := svc.GetAccountBill(ctx, usage.GetAccountBillRequest{OwnerUserID: ownerID})
		require.NoError(t, accountErr)
		require.EqualValues(t, 48_360, account.InfraTotalMicros, when)
		require.EqualValues(t, 8_400, account.Agent.InfraMicros, when)
		require.Equal(t, []usage.AgentModelUsage{
			{Model: sonnet, BillableQuantity: 0.5, ChargedMicros: 6_000},
			{Model: haiku, BillableQuantity: 4, ChargedMicros: 2_400},
		}, account.Agent.Models, "%s: per model, from AppBillLines", when)
		return bill
	}

	live := read("live")
	// The window the service itself resolved, closed by the real daily run.
	rolled, err := cycle.NewService(cycle.NewStore(pool), nil).RollupPeriod(ctx, accountID, live.PeriodStart, live.PeriodEnd)
	require.NoError(t, err)
	require.EqualValues(t, 48_360+8_400, rolled.TotalChargedMicros, "the daily run charges what the live bill showed")
	read("after the daily run")
}

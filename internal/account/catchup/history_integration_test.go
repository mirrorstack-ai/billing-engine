//go:build integration

package catchup_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/mirrorstack-ai/billing-engine/internal/account/catchup"
	"github.com/mirrorstack-ai/billing-engine/internal/shared/testutil"
)

func TestPgHistory(t *testing.T) {
	pool := testutil.NewTestDB(t)
	history := catchup.NewPgHistory(pool)
	ctx := context.Background()
	at := func(day, hour int) time.Time { return time.Date(2026, 6, day, hour, 0, 0, 0, time.UTC) }
	metrics := []string{"infra.egress.cdn.bytes"}

	newest, err := history.NewestHour(ctx, metrics)
	require.NoError(t, err)
	require.True(t, newest.IsZero(), "nothing stored")

	insert := func(metric string, recordedAt time.Time, repointedFrom any, ingestedAt time.Time) {
		_, err := pool.Exec(ctx, `
			INSERT INTO ms_billing.usage_events
			    (event_id, app_id, module_id, metric, kind, value, recorded_at, repointed_from, ingested_at)
			VALUES ($1, $2, $3, $4, 'sum', 1, $5, $6, $7)`,
			uuid.NewString(), uuid.NewString(), uuid.NewString(), metric, recordedAt, repointedFrom, ingestedAt)
		require.NoError(t, err)
	}
	insert(metrics[0], at(10, 5), nil, at(10, 6))
	insert(metrics[0], at(10, 6), nil, at(10, 8))
	insert(metrics[0], at(10, 6), nil, at(10, 9))
	// Moved to a later billing window: its own hour is repointed_from.
	insert(metrics[0], at(12, 0), at(10, 4), at(10, 7))
	// Another sync's metric.
	insert("infra.compute.ssr.request.count", at(14, 0), nil, at(14, 1))

	newest, err = history.NewestHour(ctx, metrics)
	require.NoError(t, err)
	require.Equal(t, at(10, 6), newest)

	since, err := history.FirstStored(ctx, metrics, at(10, 6))
	require.NoError(t, err)
	require.Equal(t, at(10, 8), since, "the first time something of the hour was stored")

	since, err = history.FirstStored(ctx, metrics, at(10, 7))
	require.NoError(t, err)
	require.True(t, since.IsZero(), "nothing of the hour is stored")

	since, err = history.WaitStart(ctx, "egress")
	require.NoError(t, err)
	require.True(t, since.IsZero(), "the sync does not wait")
	require.NoError(t, history.StartWait(ctx, "egress", at(10, 9)))
	require.NoError(t, history.StartWait(ctx, "egress", at(10, 11)))
	since, err = history.WaitStart(ctx, "egress")
	require.NoError(t, err)
	require.Equal(t, at(10, 9), since, "the first stop stays")
	since, err = history.WaitStart(ctx, "ssr-compute")
	require.NoError(t, err)
	require.True(t, since.IsZero(), "each sync has its own wait")

	require.NoError(t, history.EndWait(ctx, "egress"))
	since, err = history.WaitStart(ctx, "egress")
	require.NoError(t, err)
	require.True(t, since.IsZero(), "the wait is over")
}

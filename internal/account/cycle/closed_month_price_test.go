package cycle_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/mirrorstack-ai/billing-engine/internal/account/cycle"
	"github.com/mirrorstack-ai/billing-engine/internal/account/usage"
)

// billing-engine#219: a stored line meets a newly published price. It takes the
// quantity of this run; its unit price moves only where it has none.
func TestRollupPeriod_UnitPriceOfAStoredLine(t *testing.T) {
	open, closed := periodEnd.Add(-time.Second), periodEnd
	for _, c := range []struct {
		name, metric, version     string
		now                       time.Time
		stored, published, billed int64
	}{
		{"database size, paid to free", "infra.db.gib_hours", "", closed, 37, 0, 37},
		{"stored files, free to paid", "infra.storage.gib_hours", "", closed, 0, 37, 0},
		{"CDN traffic, paid to free", "infra.egress.cdn.bytes", "", closed, 37, 0, 37},
		{"with a version, paid to free", "infra.task.vcpu.hours", "1.0.0", closed, 37, 0, 37},
		{"with a version, free to paid", "infra.task.vcpu.hours", "1.0.0", closed, 0, 37, 0},
		{"a module's own meter", "orders.placed", "", closed, 37, 90, 37},
		{"a meter that had no price gets one", "orders.placed", "", closed, 0, 90, 90},
		{"an open month follows the live price", "infra.db.gib_hours", "", open, 37, 90, 90},
	} {
		t.Run(c.name, func(t *testing.T) {
			store := newFakeStore()
			raw := rawAggVersion(uuid.New(), uuid.New(), c.metric, usage.KindSum, c.version, "20")
			raw.StoredPriceMicros = &c.stored
			store.raws = []cycle.RawAggregate{raw}
			store.prices[priceKey(raw.ModuleID, c.metric)] = c.published
			svc := cycle.NewService(store, nil).WithNow(func() time.Time { return c.now })

			sum, err := svc.RollupPeriod(context.Background(), uuid.New(), periodStart, periodEnd)
			require.NoError(t, err)
			require.Equal(t, c.billed, sum.Aggregates[0].UnitPriceMicros)
			require.Equal(t, 20*c.billed, sum.Aggregates[0].RawCostMicros)
		})
	}
}

package cycle_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/mirrorstack-ai/billing-engine/internal/account/cycle"
	"github.com/mirrorstack-ai/billing-engine/internal/account/usage"
)

func (f *fakeStore) StoredLinePrices(_ context.Context, periodID uuid.UUID) (map[cycle.LineKey]int64, error) {
	out := map[cycle.LineKey]int64{}
	for k, a := range f.aggregates {
		if k.period == periodID.String() {
			out[cycle.LineKey{AppID: a.AppID.String(), ModuleID: a.ModuleID.String(), Metric: a.Metric, Model: a.Model,
				ModuleVersion: a.ModuleVersion, Kind: a.Kind, DevServed: a.DevServed}] = a.UnitPriceMicros
		}
	}
	return out, nil
}

// billing-engine#219: a new price, then a late event, then the run again. The
// line takes the new quantity; its unit price moves only where it has none.
func TestRollupPeriod_UnitPriceOnARerun(t *testing.T) {
	open, closed := periodEnd.Add(-time.Second), periodEnd
	for _, c := range []struct {
		name, metric, version      string
		now                        time.Time
		first, published, expected int64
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
			app, mod := uuid.New(), uuid.New()
			svc := cycle.NewService(store, nil).WithNow(func() time.Time { return c.now })
			run := func(quantity string, price int64) cycle.MetricAggregate {
				store.raws = []cycle.RawAggregate{rawAggVersion(app, mod, c.metric, usage.KindSum, c.version, quantity)}
				store.prices[priceKey(mod, c.metric)] = price
				sum, err := svc.RollupPeriod(context.Background(), uuid.New(), periodStart, periodEnd)
				require.NoError(t, err)
				return sum.Aggregates[0]
			}
			run("10", c.first)
			line := run("20", c.published)
			require.Equal(t, "20", line.BillableQuantity)
			require.Equal(t, c.expected, line.UnitPriceMicros)
			require.Equal(t, 20*c.expected, line.RawCostMicros)
		})
	}
}

type unreadableLines struct{ *fakeStore }

func (unreadableLines) StoredLinePrices(context.Context, uuid.UUID) (map[cycle.LineKey]int64, error) {
	return nil, errors.New("read failed")
}

// A failed read must not fall through to the live price.
func TestRollupPeriod_StoredPricesUnreadable(t *testing.T) {
	store := newFakeStore()
	store.raws = []cycle.RawAggregate{rawAgg(uuid.New(), uuid.New(), "orders.placed", usage.KindSum, "1")}
	_, err := cycle.NewService(unreadableLines{store}, nil).RollupPeriod(context.Background(), uuid.New(), periodStart, periodEnd)
	require.Error(t, err)
	require.Empty(t, store.aggregates)
}

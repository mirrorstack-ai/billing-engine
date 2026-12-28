package cycle

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/mirrorstack-ai/billing-engine/internal/account/db"
	"github.com/mirrorstack-ai/billing-engine/internal/account/usage"
)

// modelPriceRow answers LookupModelPrice with one row and fails every other
// query, so a test that passes also proves no cheaper source was asked.
type modelPriceRow struct {
	db.DBTX
	price  int64
	active bool
}

func (m modelPriceRow) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	if !strings.Contains(sql, "-- name: LookupModelPrice ") {
		return errRow{errors.New("asked another price source: " + sql)}
	}
	return m
}

func (m modelPriceRow) Scan(dest ...any) error {
	*dest[0].(*int64) = m.price
	*dest[1].(*bool) = m.active
	return nil
}

type errRow struct{ err error }

func (r errRow) Scan(...any) error { return r.err }

func TestMetricPriceMicros_ARetiredModelIsPricedAtItsLastPrice(t *testing.T) {
	for _, tc := range []struct{ metric, model string }{
		{"infra.ai.input.tokens", "a-retired-model"},
		{"infra.task.gpu.hours", usage.TaskGPUModelG5GXlarge},
	} {
		for _, active := range []bool{true, false} {
			store := &pgxStore{q: db.New(modelPriceRow{price: 3000, active: active})}
			price, priced, err := store.MetricPriceMicros(context.Background(), uuid.New(), tc.metric, tc.model, "")
			require.NoError(t, err, "%s active=%t", tc.metric, active)
			require.True(t, priced)
			require.EqualValues(t, 3000, price, "%s active=%t", tc.metric, active)
		}
	}
}

func TestMetricPriceMicros_ARetiredGPUModelWithoutAPriceIsStillRefused(t *testing.T) {
	store := &pgxStore{q: db.New(modelPriceRow{price: 0, active: false})}
	_, _, err := store.MetricPriceMicros(context.Background(), uuid.New(), "infra.task.gpu.hours", usage.TaskGPUModelG5GXlarge, "")
	require.ErrorIs(t, err, ErrTaskGPUModelPrice)
}

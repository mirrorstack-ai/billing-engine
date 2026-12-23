package cycle

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"

	"github.com/mirrorstack-ai/billing-engine/internal/account/db"
	"github.com/mirrorstack-ai/billing-engine/internal/account/usage"
)

// priceTables answers the single-row price lookups of MetricPriceMicros: the
// row values by query name, and by module id where the query takes one.
type priceTables struct {
	db.DBTX
	rows map[string][]any
}

func (p priceTables) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	name := strings.Fields(sql)[2] // "-- name: X :one"
	if name == "LookupMetricPrice" {
		name += "/" + args[0].(string)
	}
	return priceRow(p.rows[name])
}

type priceRow []any

func (r priceRow) Scan(dest ...any) error {
	if r == nil {
		return pgx.ErrNoRows
	}
	for i, d := range dest {
		switch d := d.(type) {
		case *int64:
			*d = r[i].(int64)
		case *bool:
			*d = r[i].(bool)
		case *pgtype.Int8:
			*d = r[i].(pgtype.Int8)
		}
	}
	return nil
}

// Where the price stored with a version (migration 100) stands among the others.
func TestMetricPriceMicros_InfraVersionPriceOrder(t *testing.T) {
	mod := uuid.New()
	micros := func(n int64) []any { return []any{pgtype.Int8{Int64: n, Valid: true}} }
	liveModule, livePlatform := "LookupMetricPrice/"+mod.String(), "LookupMetricPrice/"+usage.PlatformInfraModuleID().String()

	for name, tc := range map[string]struct {
		model, version string
		stored         []any
		modelPrice     []any
		want           int64
	}{
		// ms.AbsorbInfra() stores 0 for the infra.ai.* metrics too; a model's own
		// price has always come before that 0.
		"a model price beats an absorbed 0": {"m", "1.0.0", micros(0), []any{int64(100), true}, 100},
		"the stored price beats the live":   {"", "1.0.0", micros(3), nil, 3},
		"stored none is the platform price": {"", "1.0.0", []any{pgtype.Int8{}}, nil, 1},
		"nothing stored is the live price":  {"", "1.0.0", nil, nil, 9},
		"no version is the live price":      {"", "", micros(3), nil, 9},
	} {
		t.Run(name, func(t *testing.T) {
			store := &pgxStore{q: db.New(priceTables{rows: map[string][]any{
				"LookupInfraVersionPrice": tc.stored,
				"LookupModelPrice":        tc.modelPrice,
				liveModule:                micros(9),
				livePlatform:              micros(1),
			}})}
			got, priced, err := store.MetricPriceMicros(context.Background(), mod, "infra.ai.input.tokens", tc.model, tc.version)
			require.NoError(t, err)
			require.True(t, priced)
			require.Equal(t, tc.want, got)
		})
	}
}

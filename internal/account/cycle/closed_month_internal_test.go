package cycle

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/mirrorstack-ai/billing-engine/internal/account/db"
)

// Only the line with the same key takes the stored price: a late event that
// opens another line (another app, model, dev tunnel, ...) is priced live.
func TestKeepStoredPrices(t *testing.T) {
	app, module := uuid.New(), uuid.New()
	line := RawAggregate{AppID: app, ModuleID: module, Metric: "m", Kind: "sum", Model: "a", ModuleVersion: "1.0.0"}
	raws := []RawAggregate{line}
	for _, change := range []func(*RawAggregate){
		func(r *RawAggregate) { r.AppID = uuid.New() },
		func(r *RawAggregate) { r.ModuleID = uuid.New() },
		func(r *RawAggregate) { r.Metric = "n" },
		func(r *RawAggregate) { r.Kind = "peak" },
		func(r *RawAggregate) { r.Model = "b" },
		func(r *RawAggregate) { r.ModuleVersion = "1.1.0" },
		func(r *RawAggregate) { r.DevServed = true },
	} {
		other := line
		change(&other)
		raws = append(raws, other)
	}
	keepStoredPrices(raws, []db.StoredLinePricesRow{{AppID: app.String(), ModuleID: module.String(),
		Metric: "m", Kind: "sum", Model: "a", ModuleVersion: "1.0.0", UnitPriceMicros: 37}})
	require.EqualValues(t, 37, *raws[0].StoredPriceMicros)
	for _, other := range raws[1:] {
		require.Nil(t, other.StoredPriceMicros, "%+v", other)
	}
}

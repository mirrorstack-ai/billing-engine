package cycle

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/mirrorstack-ai/billing-engine/internal/account/db"
)

// Only the line with the same key takes the stored price: a late event that
// opens another line (here a dev tunnel one) is priced live.
func TestKeepStoredPrices(t *testing.T) {
	app, module := uuid.New(), uuid.New()
	line := RawAggregate{AppID: app, ModuleID: module, Metric: "m", Kind: "sum", ModuleVersion: "1.0.0"}
	other := line
	other.DevServed = true
	raws := []RawAggregate{line, other}
	keepStoredPrices(raws, []db.StoredLinePricesRow{{AppID: app.String(), ModuleID: module.String(),
		Metric: "m", Kind: "sum", ModuleVersion: "1.0.0", UnitPriceMicros: 37}})
	require.EqualValues(t, 37, *raws[0].StoredPriceMicros)
	require.Nil(t, raws[1].StoredPriceMicros)
}

package cycle

import (
	"context"

	"github.com/mirrorstack-ai/billing-engine/internal/account/db"
)

// linePrice is the price of one line: in a closed month the one the line is
// already stored with (billing-engine#219), else the live one. A stored 0 is a
// real price on a reserved metric, where a missing price fails the rollup. On a
// module's own meter it can also mean "no price yet", so it is looked up again.
func (s *Service) linePrice(ctx context.Context, closed bool, raw RawAggregate) (int64, bool, error) {
	if p := raw.StoredPriceMicros; closed && p != nil && (*p > 0 || isReservedMetric(raw.Metric)) {
		return *p, true, nil
	}
	return s.store.MetricPriceMicros(ctx, raw.ModuleID, raw.Metric, raw.Model, raw.ModuleVersion)
}

// keepStoredPrices puts on each line the unit price of its stored line.
func keepStoredPrices(raws []RawAggregate, stored []db.StoredLinePricesRow) {
	type key struct {
		app, module, metric, model, version, kind string
		devServed                                 bool
	}
	prices := make(map[key]int64, len(stored))
	for _, r := range stored {
		prices[key{r.AppID, r.ModuleID, r.Metric, r.Model, r.ModuleVersion, string(r.Kind), r.DevServed}] = r.UnitPriceMicros
	}
	for i, r := range raws {
		k := key{r.AppID.String(), r.ModuleID.String(), r.Metric, r.Model, r.ModuleVersion, string(r.Kind), r.DevServed}
		if price, ok := prices[k]; ok {
			raws[i].StoredPriceMicros = &price
		}
	}
}

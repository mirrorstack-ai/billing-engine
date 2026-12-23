package cycle

import (
	"context"

	"github.com/google/uuid"

	"github.com/mirrorstack-ai/billing-engine/internal/account/usage"
)

// LineKey names one stored line of one period.
type LineKey struct {
	AppID, ModuleID, Metric, Model, ModuleVersion string
	Kind                                          usage.Kind
	DevServed                                     bool
}

// linePrice is the price a closed month already has for this line (kept), else
// the live one (billing-engine#219). A stored 0 is a real price on a reserved
// metric, where a missing price fails the rollup. On a module's own meter it can
// also mean "no price yet", so that line is looked up again.
func (s *Service) linePrice(ctx context.Context, kept map[LineKey]int64, raw RawAggregate) (int64, bool, error) {
	price, ok := kept[LineKey{raw.AppID.String(), raw.ModuleID.String(), raw.Metric, raw.Model, raw.ModuleVersion, raw.Kind, raw.DevServed}]
	if ok && (price > 0 || isReservedMetric(raw.Metric)) {
		return price, true, nil
	}
	return s.store.MetricPriceMicros(ctx, raw.ModuleID, raw.Metric, raw.Model, raw.ModuleVersion)
}

func (s *pgxStore) StoredLinePrices(ctx context.Context, periodID uuid.UUID) (map[LineKey]int64, error) {
	rows, err := s.q.StoredLinePrices(ctx, periodID.String())
	if err != nil {
		return nil, err
	}
	out := make(map[LineKey]int64, len(rows))
	for _, r := range rows {
		out[LineKey{r.AppID, r.ModuleID, r.Metric, r.Model, r.ModuleVersion, usage.Kind(r.Kind), r.DevServed}] = r.UnitPriceMicros
	}
	return out, nil
}

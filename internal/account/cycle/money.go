package cycle

import (
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/mirrorstack-ai/billing-engine/internal/account/usage"
)

// Money in this package is integer micro-dollars (1e-6 USD), end to end. The
// only fractional arithmetic happens inside big.Rat (exact rationals); every
// value that crosses a boundary is a rounded int64. NEVER float for money —
// this matches the #16 (usage/budget) precedent (usage.MicrosFromNumeric uses
// the same big.Rat round-half-up).

// rawCostMicros computes raw_cost = billable_quantity × unit_price_micros,
// rounded half-up to the whole micro. billable_quantity may be fractional (a
// time-weighted integral yields byte-hours), so the product is taken in big.Rat
// and rounded once at the boundary. unit_price_micros is a whole-micro int64.
func rawCostMicros(quantity string, unitPriceMicros int64) (int64, error) {
	qty, ok := new(big.Rat).SetString(quantity)
	if !ok {
		return 0, fmt.Errorf("parse billable quantity %q", quantity)
	}
	product := new(big.Rat).Mul(qty, new(big.Rat).SetInt64(unitPriceMicros))
	return roundRatHalfUp(product)
}

// chargedMicros computes the customer charge in ONE rounding pass:
//
//	charged = round_half_up(quantity × unit_price × num/den)
//
// It is deliberately NOT round_half_up(rawCost × num/den): a second rounding on
// an already-rounded rawCost diverges from the single declared round for
// fractional quantities (e.g. qty=0.1, price=13, 12/10 → single-pass 2 micros,
// two-pass 1). The whole product is held in exact big.Rat and rounded once.
// For the identity multiplier (num==den, custom metrics) the result equals
// rawCost exactly, so the snapshot stays consistent. den must be > 0 (enforced
// by the DB CHECK and the call sites).
func chargedMicros(quantity string, unitPriceMicros int64, num, den int) (int64, error) {
	if den == 0 || num == den {
		// Identity multiplier: charged == rawCost. Reuse the single-round
		// rawCost so the two snapshotted columns agree exactly.
		return rawCostMicros(quantity, unitPriceMicros)
	}
	qty, ok := new(big.Rat).SetString(quantity)
	if !ok {
		return 0, fmt.Errorf("parse billable quantity %q", quantity)
	}
	product := new(big.Rat).Mul(qty, new(big.Rat).SetInt64(unitPriceMicros))
	scaled := new(big.Rat).Mul(product, big.NewRat(int64(num), int64(den)))
	return roundRatHalfUp(scaled)
}

// maxLineMicros is the most one usage line of one period may cost: 1e15 micros,
// US$1 billion, the cap the budget engine already puts on a limit (migration
// 014). An amount above it is a broken number, not a bill. The bound also keeps
// the period total far from the int64 edge, so which line is set aside depends
// on that line alone and never on the order the lines are read in.
const maxLineMicros = 1_000_000_000_000_000

// lineMicros prices one rolled-up line: raw_cost = pricedQuantity × unit_price,
// and charged = the same product with the markup applied in ONE rounding pass
// (NOT a second round on raw_cost, see chargedMicros). An error means the line
// has no billable amount; the caller sets that line aside and goes on.
//
// pricedQuantity is the quantity ACTUALLY fed into raw_cost/charged: for peak it
// is the version's MAX window-prorated by (window_v / P) — a genuinely NEW
// factor, since peak's original price convention had ZERO time-weighting (see
// RollupPeakKind's query comment). Every other kind (time_weighted, count, sum)
// prices its raw billable_quantity UNCHANGED: time_weighted's byte-hours
// integral is already fully time-weighted (scaling it again would
// double-normalize — see RollupTimeWeightedKind's query comment), and the
// additive kinds were never prorated. The PERSISTED billable_quantity always
// stays the raw, unscaled representative level — proration is pricing-only.
//
// KEYED peak (aggregation_key="subject", e.g. monthly active users) is prorated
// by the SAME factor (core-v2#1665): its per-version line sums the subjects seen
// under that version, and a subject who stays active across N version handoffs is
// in all N lines — at 100% each that was N x the period price. Σ window_v == P
// (RollupKeyedPeakKind), so the same subject across any number of versions totals
// exactly one period price.
func lineMicros(raw RawAggregate, unitPriceMicros int64, num, den int, periodSeconds *big.Rat) (rawCost, charged int64, err error) {
	pricedQuantity := raw.BillableQuantity
	if raw.Kind == usage.KindPeak {
		pricedQuantity, err = prorateLevelQuantity(raw.BillableQuantity, raw.ActiveSeconds, periodSeconds)
		if err != nil {
			return 0, 0, fmt.Errorf("compute window-prorated peak quantity: %w", err)
		}
	}
	rawCost, err = rawCostMicros(pricedQuantity, unitPriceMicros)
	if err != nil {
		return 0, 0, fmt.Errorf("compute raw cost: %w", err)
	}
	charged, err = chargedMicros(pricedQuantity, unitPriceMicros, num, den)
	if err != nil {
		return 0, 0, fmt.Errorf("compute charged cost: %w", err)
	}
	if rawCost < 0 || charged < 0 || rawCost > maxLineMicros || charged > maxLineMicros {
		return 0, 0, fmt.Errorf("line amount %d micros is outside 0..%d", charged, int64(maxLineMicros))
	}
	return rawCost, charged, nil
}

// periodSecondsRat returns the EXACT rollup period length in seconds, as a
// big.Rat (period_end − period_start, taken from Go's nanosecond-precision
// time.Duration — never float). This is P in the unified level model
// (charge_v = representative_level_v × (window_v / P) × price_v,
// docs-temp/usage-time-pricing/design.md): the peak window-proration
// denominator, and the basis for the period_days reproducibility snapshot.
// Callers validate periodEnd.After(periodStart) before this is called
// (RollupPeriod's InvalidInput guard), so the result is always positive.
func periodSecondsRat(periodStart, periodEnd time.Time) *big.Rat {
	return new(big.Rat).SetFrac(big.NewInt(periodEnd.Sub(periodStart).Nanoseconds()), big.NewInt(1_000_000_000))
}

// ratDecimalString renders a big.Rat as its exact (or precision-bounded)
// decimal string, matching numericString's rendering rule (terminating
// fractions render exactly; a non-terminating fraction is bounded to
// ratStringPrec places — display-only, quantity/window values never carry
// money through this path). Factored out of numericString so the
// period_days snapshot (built straight from a big.Rat, not a pgtype.Numeric
// read back from Postgres) can reuse the identical rendering.
func ratDecimalString(r *big.Rat) string {
	if r.IsInt() {
		return r.Num().String()
	}
	return r.FloatString(ratStringPrec)
}

// prorateLevelQuantity scales a LEVEL metric's billable quantity (peak's
// version-scoped MAX) by its active-window fraction (activeSeconds / P) —
// the window_v/P factor in the unified level model. It is PRICING-ONLY: the
// persisted usage_aggregates.billable_quantity keeps the raw, unscaled
// representative level (design: "keep the SAME per-kind meaning as today").
// The returned string is fed straight into rawCostMicros/chargedMicros,
// which already parse via big.Rat.SetString — this deliberately returns the
// exact "num/den" fraction form (big.Rat.RatString) rather than rounding to
// a decimal, so no precision is lost before the single money-rounding pass.
//
// activeSeconds == "" means no window data is available for this row — a
// unit-test fake bypassing the real rollup SQL (activeSeconds is a real,
// SQL-computed dimension only the integration-tested pgxStore populates), or
// (defensively) any row this isn't wired for — and is treated as the WHOLE
// period (factor 1, i.e. no scaling), so a caller that never populates
// window data sees byte-for-byte unchanged behavior. time_weighted never
// calls this (see RollupTimeWeightedKind's query comment: its integral is
// already fully time-weighted; scaling it again would double-normalize).
func prorateLevelQuantity(quantity, activeSeconds string, periodSeconds *big.Rat) (string, error) {
	if activeSeconds == "" {
		return quantity, nil
	}
	qty, ok := new(big.Rat).SetString(quantity)
	if !ok {
		return "", fmt.Errorf("parse billable quantity %q", quantity)
	}
	active, ok := new(big.Rat).SetString(activeSeconds)
	if !ok {
		return "", fmt.Errorf("parse active seconds %q", activeSeconds)
	}
	if periodSeconds.Sign() <= 0 {
		return "", fmt.Errorf("period seconds must be positive, got %s", periodSeconds.RatString())
	}
	scaled := new(big.Rat).Quo(active, periodSeconds)
	scaled.Mul(scaled, qty)
	return scaled.RatString(), nil
}

// takeMicros computes platform_take = round_half_up(num/den × base). base is
// (income − infra) in whole micros; the take is a fraction of it (15/100 or
// 30/100). den must be > 0.
func takeMicros(base int64, num, den int) (int64, error) {
	if den == 0 {
		return 0, nil
	}
	scaled := new(big.Rat).SetFrac(
		new(big.Int).Mul(big.NewInt(base), big.NewInt(int64(num))),
		big.NewInt(int64(den)),
	)
	return roundRatHalfUp(scaled)
}

// centsFromMicros converts a micro-dollar amount to whole cents, round-half-up,
// for the Stripe boundary — Stripe amounts are integer minor units (cents),
// never micro-dollars and never float. 1 cent = 10_000 micro-dollars, so
// cents = round_half_up(micros / 10_000). The single big.Rat round matches the
// money rounding convention used everywhere else in this package (one
// deterministic rounding point). micros is non-negative at this call site (an
// arrears charge), so half-up is the conventional merchant rounding; the
// overflow guard in roundRatHalfUp still applies (cents ≤ micros, so a value
// that fit as micros fits as cents).
func centsFromMicros(micros int64) (int64, error) {
	r := new(big.Rat).SetFrac(big.NewInt(micros), big.NewInt(microsPerCent))
	return roundRatHalfUp(r)
}

// microsPerCent is the micro-dollar value of one cent (1e-2 USD = 10_000 ×
// 1e-6 USD). The micros → cents conversion factor at the Stripe boundary.
const microsPerCent = 10_000

// collectableMicros is the micro value a provider collection would actually
// take: the derived micros rounded to whole cents, expressed back in micros.
//
// It is NOT the same number as the derived micros, and the difference is the
// whole reason this exists. A legacy collection charges
// centsFromMicros(derived) cents, so an intent sealed with the raw derived
// micros attests to a figure the customer was never charged — off by up to
// half a cent per charge, in whichever direction the rounding went.
//
// That is a repricing, and it is invisible to the shadow reconciliation of
// docs/DESIGN.md §11: shadow compares the new rater against billing history,
// not the sealed intent against the legacy leg it replaced.
//
// Rounding here also makes the executor's own micros→cents step idempotent —
// it re-rounds a figure that is already whole cents — so the customer's
// bundle, the sealed total and the card charge are one number rather than
// three that usually agree.
func collectableMicros(micros int64) (int64, error) {
	cents, err := centsFromMicros(micros)
	if err != nil {
		return 0, err
	}
	return cents * microsPerCent, nil
}

// roundRatHalfUp rounds a big.Rat to the nearest integer, halves up (toward +∞
// on a .5 tie). Identical rounding to usage.roundRatHalfUp — money rounds at one
// deterministic point so the rollup and the live summary agree to the micro.
// Costs are non-negative, so half-up is the conventional merchant rounding.
//
// It returns an error rather than silently wrapping when the result does not
// fit in int64: big.Int.Int64() returns the low 64 bits on overflow, which
// would produce a silently-wrong (possibly negative) charge. billable_quantity
// (unbounded NUMERIC) × unit_price_micros (BIGINT) has no DB-side cap here (the
// budget engine caps limit_micros at 1e15; the rollup has no equivalent), so a
// large quantity × price can exceed int64 — guard it.
func roundRatHalfUp(r *big.Rat) (int64, error) {
	num := new(big.Int).Set(r.Num())
	den := r.Denom()
	q := new(big.Int)
	rem := new(big.Int)
	q.QuoRem(num, den, rem) // truncates toward zero
	// Normalize toward floor for negative values (defensive; costs ≥ 0).
	if rem.Sign() < 0 {
		q.Sub(q, big.NewInt(1))
		rem.Add(rem, den)
	}
	// remainder×2 ≥ denom → round up.
	if new(big.Int).Mul(rem, big.NewInt(2)).Cmp(den) >= 0 {
		q.Add(q, big.NewInt(1))
	}
	// int64 holds values whose magnitude needs ≤ 63 bits; anything wider would
	// wrap silently in Int64().
	if q.BitLen() > 63 {
		return 0, fmt.Errorf("money value %s overflows int64 micros", q.String())
	}
	return q.Int64(), nil
}

// numericString renders a pgtype.Numeric to its exact decimal string for
// carrying the billable_quantity through the Service without a float round-trip.
// An invalid/NULL numeric renders "0".
func numericString(n pgtype.Numeric) string {
	if !n.Valid || n.NaN || n.InfinityModifier != 0 || n.Int == nil {
		return "0"
	}
	// Reconstruct Int × 10^Exp as a big.Rat, then render exactly.
	rat := new(big.Rat).SetInt(n.Int)
	if n.Exp >= 0 {
		mul := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n.Exp)), nil)
		rat.Mul(rat, new(big.Rat).SetInt(mul))
	} else {
		div := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(-n.Exp)), nil)
		rat.Quo(rat, new(big.Rat).SetInt(div))
	}
	if rat.IsInt() {
		return rat.Num().String()
	}
	// A finite decimal renders exactly with enough digits; -1 prec emits the
	// shortest exact decimal for a terminating fraction and a faithful value
	// otherwise (quantities are display values — money never flows through here).
	return rat.FloatString(ratStringPrec)
}

// ratStringPrec bounds the decimal places when a quantity is a non-terminating
// fraction. byte-hours / integrals are the only fractional quantities and are
// far below this precision; money never uses this path.
const ratStringPrec = 12

// numericFromString builds the pgtype.Numeric the generated upsert expects for
// the NUMERIC billable_quantity column, from the exact decimal string.
func numericFromString(s string) (pgtype.Numeric, error) {
	if s == "" {
		s = "0"
	}
	var n pgtype.Numeric
	if err := n.Scan(s); err != nil {
		return pgtype.Numeric{}, fmt.Errorf("encode numeric from %q: %w", s, err)
	}
	return n, nil
}

// nullableNumericFromString builds the pgtype.Numeric for the NULLABLE
// active_seconds / period_days columns (migration 044): nil → a NULL write
// (Valid=false — the additive kinds never carry a window), a non-nil pointer
// → the exact decimal string, same encoding as numericFromString. Unlike
// numericFromString, an empty pointee is NOT special-cased to "0" — a
// genuinely empty string here would be a caller bug, not an absent value
// (absence is nil, not "").
func nullableNumericFromString(s *string) (pgtype.Numeric, error) {
	if s == nil {
		return pgtype.Numeric{}, nil // Valid=false → NULL
	}
	var n pgtype.Numeric
	if err := n.Scan(*s); err != nil {
		return pgtype.Numeric{}, fmt.Errorf("encode nullable numeric from %q: %w", *s, err)
	}
	return n, nil
}

// reservedMetricPrefixes are the platform-measured namespaces (design §3a).
// A reserved-name aggregate is a platform-infra / built-in line: it carries the
// 12/10 customer markup (cost × 1.2). These metrics are not ingested until PR
// #10 — RecordUsage rejects them from the SDK — so in practice the rollup never
// sees one today; the plane logic is implemented + defaults safely. Mirrors
// usage.reservedMetricPrefixes (kept local to avoid widening the usage package
// API for a single internal consumer).
var reservedMetricPrefixes = []string{"platform.", "infra."}

// isReservedMetric reports whether the metric falls in a platform-measured
// namespace (→ the 12/10 markup plane). Case-sensitive, matching the ingest
// gate.
func isReservedMetric(metric string) bool {
	for _, p := range reservedMetricPrefixes {
		if strings.HasPrefix(metric, p) {
			return true
		}
	}
	return false
}

package usage_test

import (
	"testing"

	"github.com/mirrorstack-ai/billing-engine/internal/account/usage"
)

// TestExtraModulesMicros_EachAppUsesItsOwnPlan: every app has the allowance of
// its own plan, extras are sold in whole blocks of 5 for $5, and apps never
// share an allowance or a block.
func TestExtraModulesMicros_EachAppUsesItsOwnPlan(t *testing.T) {
	t.Parallel()

	app := func(p usage.Plan, count int) usage.AppModules {
		return usage.AppModules{Plan: p, Count: count}
	}
	for _, c := range []struct {
		name string
		apps []usage.AppModules
		want int64
	}{
		{"no apps", nil, 0},
		{"free with 4", []usage.AppModules{app(usage.PlanFree, 4)}, 0},
		{"free with 5", []usage.AppModules{app(usage.PlanFree, 5)}, 5_000_000},
		{"free with 9 fills the block", []usage.AppModules{app(usage.PlanFree, 9)}, 5_000_000},
		{"free with 10 opens the next", []usage.AppModules{app(usage.PlanFree, 10)}, 10_000_000},
		{"pro with 10", []usage.AppModules{app(usage.PlanPro, 10)}, 0},
		{"pro with 11", []usage.AppModules{app(usage.PlanPro, 11)}, 5_000_000},
		{"business with 30", []usage.AppModules{app(usage.PlanBusiness, 30)}, 0},
		{"pro with 8 and free with 3", []usage.AppModules{app(usage.PlanPro, 8), app(usage.PlanFree, 3)}, 0},
		{"free room of one app is not lent", []usage.AppModules{app(usage.PlanPro, 0), app(usage.PlanFree, 5)}, 5_000_000},
		{"two apps one over pay a block each", []usage.AppModules{app(usage.PlanPro, 11), app(usage.PlanFree, 5)}, 10_000_000},
	} {
		if got := usage.ExtraModulesMicros(c.apps...); got != c.want {
			t.Errorf("%s: ExtraModulesMicros = %d, want %d", c.name, got, c.want)
		}
	}
}

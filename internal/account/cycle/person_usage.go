// The personal twin of the organization attach sweep (org.go): usage of a
// person's app that was stored without their account.
package cycle

import (
	"context"
	"log/slog"

	"github.com/mirrorstack-ai/billing-engine/internal/account/billing"
	"github.com/mirrorstack-ai/billing-engine/internal/billingperiod"
)

// PersonUsageSweepSummary counts one pass of SweepUnownedPersonUsage.
type PersonUsageSweepSummary struct {
	People          int   // accounts with unowned usage
	RepointedEvents int64 // events given to their account
	Failed          int   // per-account failures (counted, never abort the pass)
}

// SweepUnownedPersonUsage gives each activated personal account the usage of
// its own apps that has no account yet: it was stored before the person had a
// billing account. As on the organization path it lands in the account's
// currently open window, so it is on the next bill once and no closed period
// changes. A second pass finds nothing left to move.
func (s *Service) SweepUnownedPersonUsage(ctx context.Context) (*PersonUsageSweepSummary, error) {
	accounts, err := s.store.PeopleWithUnownedUsage(ctx)
	if err != nil {
		return nil, billing.Internal("list people with unowned usage failed", err)
	}
	summary := &PersonUsageSweepSummary{People: len(accounts)}
	for _, accountID := range accounts {
		activatedAt, activated, err := s.store.AccountActivation(ctx, accountID)
		if err != nil {
			slog.ErrorContext(ctx, "account activation lookup for usage sweep failed", "account_id", accountID, "error", err)
			summary.Failed++
			continue
		}
		if !activated {
			continue
		}
		windowStart, _ := billingperiod.AnchoredPeriodWindow(s.nowFn().UTC(), billingperiod.AnchorDay(activatedAt))
		repointed, err := s.store.RepointPersonNullAccountEvents(ctx, accountID, windowStart)
		if err != nil {
			slog.ErrorContext(ctx, "personal usage attach sweep failed", "account_id", accountID, "error", err)
			summary.Failed++
			continue
		}
		summary.RepointedEvents += repointed
	}
	return summary, nil
}

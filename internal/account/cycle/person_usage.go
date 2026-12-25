// The personal twin of the organization attach sweep (org.go): usage of a
// person's app that was stored without their account.
package cycle

import (
	"context"
	"log/slog"
	"time"

	"github.com/mirrorstack-ai/billing-engine/internal/account/billing"
	"github.com/mirrorstack-ai/billing-engine/internal/billingperiod"
)

// personSweepListReach covers the open month and the month before it for every
// anchor day: two months are 62 days at most.
const personSweepListReach = 62 * 24 * time.Hour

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
//
// Only usage of the open month and of the finished month before it is taken:
// nobody gets an old amount on a bill. Older rows stay without an account.
func (s *Service) SweepUnownedPersonUsage(ctx context.Context) (*PersonUsageSweepSummary, error) {
	now := s.nowFn().UTC()
	accounts, err := s.store.PeopleWithUnownedUsage(ctx, now.Add(-personSweepListReach))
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
		anchor := billingperiod.AnchorDay(activatedAt)
		windowStart, _ := billingperiod.AnchoredPeriodWindow(now, anchor)
		since, _ := billingperiod.AnchoredPeriodWindow(windowStart.Add(-time.Nanosecond), anchor)
		repointed, err := s.store.RepointPersonNullAccountEvents(ctx, accountID, since, windowStart)
		if err != nil {
			slog.ErrorContext(ctx, "personal usage attach sweep failed", "account_id", accountID, "error", err)
			summary.Failed++
			continue
		}
		summary.RepointedEvents += repointed
	}
	return summary, nil
}

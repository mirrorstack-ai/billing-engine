package cycle_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/mirrorstack-ai/billing-engine/internal/account/cycle"
)

func TestSweepUnownedPersonUsage_MovesIntoEachAccountsOpenWindow(t *testing.T) {
	store := newFakeStore()
	broken, person, noCard := uuid.New(), uuid.New(), uuid.New()
	store.peopleUnowned = []uuid.UUID{broken, person, noCard}
	store.errPersonRepoint = broken
	store.personEvents = map[uuid.UUID]int64{person: 4, noCard: 9}
	store.activation[broken] = time.Date(2026, 7, 6, 12, 0, 0, 0, time.UTC)
	store.activation[person] = time.Date(2026, 7, 6, 12, 0, 0, 0, time.UTC)
	now := time.Date(2026, 9, 2, 12, 0, 0, 0, time.UTC)

	summary, err := cycle.NewService(store, nil).WithNow(func() time.Time { return now }).
		SweepUnownedPersonUsage(context.Background())

	require.NoError(t, err)
	assert.Equal(t, &cycle.PersonUsageSweepSummary{People: 3, RepointedEvents: 4, Failed: 1}, summary,
		"one failing account does not stop the pass; an account without a card is skipped")
	assert.Equal(t, map[uuid.UUID]time.Time{person: time.Date(2026, 8, 6, 0, 0, 0, 0, time.UTC)}, store.personWindows)
	assert.Equal(t, map[uuid.UUID]time.Time{person: time.Date(2026, 7, 6, 0, 0, 0, 0, time.UTC)}, store.personSince,
		"usage is taken from the start of the month before the open one")
	assert.Equal(t, now.Add(-62*24*time.Hour), store.personListSince)
}

// The month before a clamped boundary keeps the account's own anchor day.
func TestSweepUnownedPersonUsage_KeepsTheAnchorDayInAShortMonth(t *testing.T) {
	store := newFakeStore()
	person := uuid.New()
	store.peopleUnowned = []uuid.UUID{person}
	store.activation[person] = time.Date(2026, 1, 31, 12, 0, 0, 0, time.UTC)
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

	_, err := cycle.NewService(store, nil).WithNow(func() time.Time { return now }).
		SweepUnownedPersonUsage(context.Background())

	require.NoError(t, err)
	assert.Equal(t, time.Date(2026, 1, 31, 0, 0, 0, 0, time.UTC), store.personSince[person])
}

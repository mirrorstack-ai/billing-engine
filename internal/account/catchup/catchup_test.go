package catchup_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/mirrorstack-ai/billing-engine/internal/account/catchup"
)

func TestStart(t *testing.T) {
	end := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)
	back := func(hours int) time.Time { return end.Add(-time.Duration(hours) * time.Hour) }
	for name, tc := range map[string]struct {
		newest, from time.Time
		gap          bool
	}{
		"nothing stored yet":            {time.Time{}, back(3), false},
		"the last closed hour":          {back(1), back(3), false},
		"the oldest hour of a lookback": {back(3), back(3), false},
		"one hour older":                {back(4), back(4), true},
		"seven days":                    {back(168), back(168), true},
		"older than seven days":         {back(1000), back(168), true},
	} {
		t.Run(name, func(t *testing.T) {
			from, gap := catchup.Start(end, 3, tc.newest)
			assert.Equal(t, tc.from, from)
			assert.Equal(t, tc.gap, gap)
		})
	}
}

func TestStoredOnTime(t *testing.T) {
	hour := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)

	assert.False(t, catchup.StoredOnTime(hour, time.Time{}))
	assert.True(t, catchup.StoredOnTime(hour, hour.Add(4*time.Hour)), "the last normal run that reads it")
	assert.False(t, catchup.StoredOnTime(hour, hour.Add(5*time.Hour)))
}

func TestMayPass(t *testing.T) {
	now := time.Date(2026, 6, 15, 12, 0, 0, 0, time.UTC)

	assert.False(t, catchup.MayPass(now, time.Time{}))
	assert.False(t, catchup.MayPass(now, now.Add(-23*time.Hour)))
	assert.True(t, catchup.MayPass(now, now.Add(-24*time.Hour)))
}

// Package catchup says which closed hours an infra sync reads after it has
// missed some, and how long it waits at an hour it cannot finish.
//
// It keeps no state of its own: what the sync has stored in
// ms_billing.usage_events is the only record of how far it got.
package catchup

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// MaxBack is the oldest hour a run goes back to.
	MaxBack = 7 * 24 * time.Hour
	// MaxWait is how long a run stays at one hour it cannot finish.
	MaxWait = 24 * time.Hour
	// Tries is how often a run tries an hour before it gives up on it.
	Tries = 3
)

// Start returns the first hour to read. end is the end of the newest closed
// hour, lookback the hours a normal run reads, newest the newest hour the sync
// has stored (zero if none). Without a gap the answer is the normal lookback.
// With a gap it is the newest stored hour itself, at most MaxBack before end.
func Start(end time.Time, lookback int, newest time.Time) (from time.Time, gap bool) {
	from = end.Add(-time.Duration(lookback) * time.Hour)
	if newest.IsZero() || !newest.Before(from) {
		return from, false
	}
	if oldest := end.Add(-MaxBack); newest.Before(oldest) {
		return oldest, true
	}
	return newest.UTC(), true
}

// MayPass reports whether a run stops waiting at a failed hour and goes on.
func MayPass(now, waitingSince time.Time) bool {
	return !waitingSince.IsZero() && now.Sub(waitingSince) >= MaxWait
}

// Refused reports whether the database refuses a row for good: the organization
// it belongs to is retired (assert_org_billing_active_many, migration 052,
// SQLSTATE 55000). Trying again cannot help, so no run waits for such a row.
func Refused(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "55000"
}

// History answers what a sync has already stored. metrics names the sync: they
// are the usage metrics only it records.
type History interface {
	// NewestHour returns the newest hour with an event, zero if there is none.
	NewestHour(ctx context.Context, metrics []string) (time.Time, error)
	// WaitingSince returns when the sync first stored something of hour. With
	// nothing of that hour stored it returns when the sync last stored anything.
	WaitingSince(ctx context.Context, metrics []string, hour time.Time) (time.Time, error)
}

// PgHistory reads History from the billing database.
type PgHistory struct{ pool *pgxpool.Pool }

// NewPgHistory returns the History of pool.
func NewPgHistory(pool *pgxpool.Pool) PgHistory { return PgHistory{pool: pool} }

// An event moved to a later billing window keeps its own hour in repointed_from.
const newestHourSQL = `SELECT MAX(COALESCE(repointed_from, recorded_at))
FROM ms_billing.usage_events WHERE metric = ANY($1)`

const waitingSinceSQL = `SELECT COALESCE(
    MIN(ingested_at) FILTER (WHERE COALESCE(repointed_from, recorded_at) = $2),
    MAX(ingested_at))
FROM ms_billing.usage_events WHERE metric = ANY($1)`

// NewestHour implements History.
func (h PgHistory) NewestHour(ctx context.Context, metrics []string) (time.Time, error) {
	return h.instant(ctx, newestHourSQL, metrics)
}

// WaitingSince implements History.
func (h PgHistory) WaitingSince(ctx context.Context, metrics []string, hour time.Time) (time.Time, error) {
	return h.instant(ctx, waitingSinceSQL, metrics, hour.UTC())
}

// instant scans one nullable timestamp; NULL is the zero time.
func (h PgHistory) instant(ctx context.Context, query string, args ...any) (time.Time, error) {
	var at *time.Time
	if err := h.pool.QueryRow(ctx, query, args...).Scan(&at); err != nil {
		return time.Time{}, err
	}
	if at == nil {
		return time.Time{}, nil
	}
	return at.UTC(), nil
}

// Package catchup says which closed hours an infra sync reads after it has
// missed some, and how long it waits for a part it cannot store.
//
// How far a sync got is what it has stored in ms_billing.usage_events. The one
// thing kept besides is since when the sync waits for a failed part: at most one
// row per sync in ms_billing.webhook_events_processed, the schema's ledger of
// things seen once. A run that gets to the end removes it.
package catchup

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mirrorstack-ai/billing-engine/internal/account/billing"
)

const (
	// MaxBack is the oldest hour a run goes back to.
	MaxBack = 7 * 24 * time.Hour
	// MaxWait is how long a sync waits for parts that cannot be stored, counted
	// from its first stop until a run gets to the end again. A source that does
	// not answer is waited for without this limit.
	MaxWait = 24 * time.Hour
	// Tries is how often a run tries an hour before it gives up on it.
	Tries = 3
	// NormalReach is the lookback of both syncs. An hour first stored less than
	// this after it began was one of the normal hours of the run that stored it.
	NormalReach = 3 * time.Hour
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

// StoredOnTime reports whether an hour was first stored while it was still one
// of a normal run's hours.
func StoredOnTime(hour, first time.Time) bool {
	return !first.IsZero() && first.Sub(hour) < NormalReach
}

// PassFailedPart decides whether a catch-up run of sync goes on past an hour at
// which the source answered but a part could not be stored. old says that rows
// of the hour were stored on time, before the gap: the run goes on at once.
// At any other hour it stays until MaxWait after the sync began to wait, at
// this hour or an earlier one. waited says that this time is over.
func PassFailedPart(ctx context.Context, h History, sync string, at time.Time, old bool) (pass, waited bool, err error) {
	since, err := h.WaitStart(ctx, sync)
	switch {
	case err != nil:
		return false, false, err
	case since.IsZero() && old:
		return true, false, nil
	case since.IsZero():
		return false, false, h.StartWait(ctx, sync, at)
	}
	// The sync already waits, so the rows of the hour may be its own.
	over := at.Sub(since) >= MaxWait
	return over, over, nil
}

// ReachedEnd forgets the wait of sync: a run got to the end of its hours, so
// the next stop begins a new wait. A failure here is only logged; the next run
// that gets to the end tries again.
func ReachedEnd(ctx context.Context, h History, sync string) {
	if err := h.EndWait(ctx, sync); err != nil {
		slog.ErrorContext(ctx, "infra sync could not end its wait", "sync", sync, "error", err)
	}
}

// Refused reports whether the database refuses a row for good: the organization
// it belongs to is retired (assert_org_billing_active_many, migration 052,
// SQLSTATE 55000). Trying again cannot help, so no run waits for such a row.
func Refused(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "55000"
}

// AlreadyStored reports that the event is stored with another value: the source
// gave a different number on a later reading. The first one stays.
func AlreadyStored(err error) bool {
	var billingErr *billing.Error
	return errors.As(err, &billingErr) && billingErr.Code == billing.CodeConflict
}

// History is what a sync keeps between runs. metrics are the usage metrics only
// one sync records; sync is its name.
type History interface {
	// NewestHour returns the newest hour with an event, zero if there is none.
	NewestHour(ctx context.Context, metrics []string) (time.Time, error)
	// FirstStored returns when something of hour was first stored, zero if
	// nothing of it is.
	FirstStored(ctx context.Context, metrics []string, hour time.Time) (time.Time, error)
	// WaitStart returns since when sync waits for a failed part, zero if it
	// does not.
	WaitStart(ctx context.Context, sync string) (time.Time, error)
	// StartWait records that sync waits since at. An earlier record stays.
	StartWait(ctx context.Context, sync string, at time.Time) error
	// EndWait removes the record.
	EndWait(ctx context.Context, sync string) error
}

// PgHistory reads History from the billing database.
type PgHistory struct{ pool *pgxpool.Pool }

// NewPgHistory returns the History of pool.
func NewPgHistory(pool *pgxpool.Pool) PgHistory { return PgHistory{pool: pool} }

// An event moved to a later billing window keeps its own hour in repointed_from.
const newestHourSQL = `SELECT MAX(COALESCE(repointed_from, recorded_at))
FROM ms_billing.usage_events WHERE metric = ANY($1)`

const firstStoredSQL = `SELECT MIN(ingested_at)
FROM ms_billing.usage_events
WHERE metric = ANY($1) AND COALESCE(repointed_from, recorded_at) = $2`

const waitStartSQL = `SELECT MIN(processed_at)
FROM ms_billing.webhook_events_processed WHERE event_id = $1`

const startWaitSQL = `INSERT INTO ms_billing.webhook_events_processed (event_id, event_type, processed_at)
VALUES ($1, 'infra_sync.wait', $2) ON CONFLICT (event_id) DO NOTHING`

const endWaitSQL = `DELETE FROM ms_billing.webhook_events_processed WHERE event_id = $1`

// waitID cannot meet a webhook's id: those are the provider's own.
func waitID(sync string) string {
	return "infra-sync-wait:" + sync
}

// NewestHour implements History.
func (h PgHistory) NewestHour(ctx context.Context, metrics []string) (time.Time, error) {
	return h.instant(ctx, newestHourSQL, metrics)
}

// FirstStored implements History.
func (h PgHistory) FirstStored(ctx context.Context, metrics []string, hour time.Time) (time.Time, error) {
	return h.instant(ctx, firstStoredSQL, metrics, hour.UTC())
}

// WaitStart implements History.
func (h PgHistory) WaitStart(ctx context.Context, sync string) (time.Time, error) {
	return h.instant(ctx, waitStartSQL, waitID(sync))
}

// StartWait implements History.
func (h PgHistory) StartWait(ctx context.Context, sync string, at time.Time) error {
	_, err := h.pool.Exec(ctx, startWaitSQL, waitID(sync), at.UTC())
	return err
}

// EndWait implements History.
func (h PgHistory) EndWait(ctx context.Context, sync string) error {
	_, err := h.pool.Exec(ctx, endWaitSQL, waitID(sync))
	return err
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

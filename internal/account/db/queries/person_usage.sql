-- The personal half of the attach sweep (the organization half is in org.sql):
-- usage of a person's app that was stored before it could name their account.
--
-- A person's own apps are the roster rows that carry their account and no
-- owning org (ms_billing.apps has no owner_user_id). A row recorded before the
-- app was transferred to this account is left where the transfer left it.
--
-- Only recent usage is moved: @since is the oldest instant the query takes.
-- The repoint gets the start of the finished month before the account's open
-- one. The work list reads one @since for all accounts, so it may list an
-- account for a while whose rows are just older than that account's own limit.

-- name: PeopleWithUnownedUsage :many
SELECT a.id
FROM ms_billing.accounts a
WHERE a.owner_kind = 'user'
  AND a.activated_at IS NOT NULL
  AND EXISTS (
        SELECT 1
        FROM ms_billing.apps ap
        JOIN ms_billing.usage_events e ON e.app_id = ap.app_id
        WHERE ap.account_id = a.id
          AND ap.owner_org_id IS NULL
          AND e.account_id IS NULL
          AND COALESCE(e.occurred_at, e.recorded_at) >= @since::timestamptz
          AND NOT EXISTS (
                SELECT 1
                FROM ms_billing.app_transfer_events t
                WHERE t.app_id = ap.app_id
                  AND t.to_account = a.id
                  AND t.from_account IS DISTINCT FROM t.to_account
                  AND t.at > e.recorded_at))
ORDER BY a.id;

-- The SET is RepointOrgNullAccountEvents' (org.sql): billable time clamped to
-- the open window, so earlier usage bills once, on the next bill, and no
-- closed period changes.
-- name: RepointPersonNullAccountEvents :execrows
UPDATE ms_billing.usage_events e
SET account_id              = @account_id::uuid,
    billable_at             = GREATEST(
        COALESCE(e.occurred_at, e.recorded_at),
        @window_start::timestamptz
    ),
    occurrence_policy       = CASE
        WHEN e.observation_version = 2
         AND e.occurred_at < @window_start::timestamptz
        THEN 'first_funded'
        ELSE e.occurrence_policy
    END,
    repointed_from          = CASE WHEN e.recorded_at < @window_start::timestamptz
                                   THEN e.recorded_at ELSE e.repointed_from END,
    recorded_at             = GREATEST(e.recorded_at, @window_start::timestamptz)
FROM ms_billing.apps ap
WHERE ap.app_id = e.app_id
  AND ap.account_id = @account_id::uuid
  AND ap.owner_org_id IS NULL
  AND e.account_id IS NULL
  AND COALESCE(e.occurred_at, e.recorded_at) >= @since::timestamptz
  AND NOT EXISTS (
        SELECT 1
        FROM ms_billing.app_transfer_events t
        WHERE t.app_id = ap.app_id
          AND t.to_account = @account_id::uuid
          AND t.from_account IS DISTINCT FROM t.to_account
          AND t.at > e.recorded_at);

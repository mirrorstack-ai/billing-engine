-- Queries of the per-app module allowance (billing-engine#202): the modules of
-- an app are counted and ranked INSIDE that app and compared with the allowance
-- of its own plan (usage.ModulesIncludedCutoff), never with a pool shared by
-- the account. They stand beside the account-pool queries of module_timers.sql
-- and combined_proration_attempts.sql, which every charge and bill still reads.
--
-- No plan number is written here: a caller passes the allowance in, so
-- usage.TermsFor stays the only place that knows it.

-- LiveModuleTimerCountsByApp is the input of usage.ExtraModulesMicros for a
-- whole account: each app that has live modules, its plan and how many.
-- name: LiveModuleTimerCountsByApp :many
SELECT timer.app_id, app.plan, count(*)::bigint AS live_count
FROM ms_billing.app_module_overage_timers timer
JOIN ms_billing.apps app ON app.app_id = timer.app_id
WHERE timer.account_id = @account_id::uuid
  AND timer.removed_at IS NULL
GROUP BY timer.app_id, app.plan
ORDER BY timer.app_id;

-- OngoingModuleTimerCountsByApp counts, per app, the live modules that continue
-- into the period opening at @period_end. The two cutoffs are the ones
-- CountOngoingOverModuleTimers documents. Both follow installed_at, so the
-- modules left out are always an app's newest ones, and count minus allowance
-- equals the number of ongoing modules ranked over it.
--
-- It returns no plan on purpose: apps.plan may have moved since the boundary.
-- The plan that prices the new period is the one LiveAppModuleCountsCreatedBefore
-- returns for the same app and boundary.
-- name: OngoingModuleTimerCountsByApp :many
SELECT app_id, count(*)::bigint AS ongoing_count
FROM ms_billing.app_module_overage_timers
WHERE account_id = @account_id::uuid
  AND removed_at IS NULL
  AND installed_at < @period_end::timestamptz
  AND grace_expires_at < @period_end::timestamptz
GROUP BY app_id
ORDER BY app_id;

-- LiveModuleTimerRankInApp is LiveModuleTimerRankBefore inside one app: how many
-- of the app's live modules were installed before this one. The module is over
-- the allowance when rank >= the allowance.
-- name: LiveModuleTimerRankInApp :one
SELECT count(*)::bigint AS rank
FROM ms_billing.app_module_overage_timers
WHERE account_id = @account_id::uuid
  AND app_id = @app_id::uuid
  AND removed_at IS NULL
  AND (installed_at < @installed_at::timestamptz
       OR (installed_at = @installed_at::timestamptz AND id < @timer_id::uuid));

-- CoCreatedOverModuleTimersInApp is CoCreatedOverModuleTimers inside one app:
-- the unresolved modules the app was created with that rank over its allowance.
-- name: CoCreatedOverModuleTimersInApp :many
SELECT id
FROM (
    SELECT id, installed_at, grace_resolved,
           row_number() OVER (ORDER BY installed_at, id) AS rn
    FROM ms_billing.app_module_overage_timers
    WHERE account_id = @account_id::uuid
      AND app_id = @app_id::uuid
      AND removed_at IS NULL
) ranked
WHERE installed_at = @created_at::timestamptz
  AND grace_resolved = false
  AND rn > @included_modules::int
ORDER BY installed_at, id;

-- CoCreatedOverModuleTimersInAppForAttempt is the same set for the combined
-- creation attempt. Like CoCreatedOverModuleTimersForAttempt it leaves out a
-- module whose own charge was already started.
-- name: CoCreatedOverModuleTimersInAppForAttempt :many
SELECT id
FROM (
    SELECT id, installed_at, grace_resolved, charge_attempted_at,
           row_number() OVER (ORDER BY installed_at, id) AS rn
    FROM ms_billing.app_module_overage_timers
    WHERE account_id = @account_id::uuid
      AND app_id = @app_id::uuid
      AND removed_at IS NULL
) ranked
WHERE installed_at = @created_at::timestamptz
  AND grace_resolved = false
  AND charge_attempted_at IS NULL
  AND rn > @included_modules::int
ORDER BY installed_at, id;

-- PendingAddonModuleChargesByPlan is PendingAddonModuleCharges with each app
-- ranked alone and compared with its own plan. @plans and @modules_included are
-- the two columns of usage.ModuleAllowanceColumns.
-- name: PendingAddonModuleChargesByPlan :many
SELECT ranked.app_id,
       app.name,
       count(*)::bigint AS addon_count,
       min(ranked.grace_expires_at)::timestamptz AS charge_eta
FROM (
    SELECT app_id, installed_at, grace_expires_at, grace_resolved,
           row_number() OVER (PARTITION BY app_id ORDER BY installed_at, id) AS rn
    FROM ms_billing.app_module_overage_timers
    WHERE account_id = @account_id::uuid
      AND removed_at IS NULL
) ranked
JOIN ms_billing.apps app ON app.app_id = ranked.app_id
JOIN (
    SELECT p.plan, m.modules_included
    FROM unnest(@plans::text[]) WITH ORDINALITY AS p(plan, ord)
    JOIN unnest(@modules_included::int[]) WITH ORDINALITY AS m(modules_included, ord)
      ON m.ord = p.ord
) allowance ON allowance.plan = app.plan
WHERE ranked.rn > allowance.modules_included
  AND ranked.grace_resolved = false
  AND ranked.grace_expires_at > @now::timestamptz
  AND ranked.installed_at <> app.created_at
GROUP BY ranked.app_id, app.name
ORDER BY min(ranked.grace_expires_at), ranked.app_id;

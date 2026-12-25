// Command billing-cycle is the scheduled charge driver for Milestone D PR #6 —
// the USAGE (arrears) leg of the billing cycle. It runs per closed billing
// period, charging each account's metered usage off-session via Stripe
// (invoice item + draft invoice + auto-advance on the default PM).
//
// Dual-transport (same logic, two harnesses):
//   - AWS_LAMBDA_FUNCTION_NAME set → lambda.Start(handler), driven by an
//     EventBridge Scheduler singleton in production (a CloudWatchEvent).
//   - Otherwise → a one-shot local run (make dev-cycle / go run .), so dev
//     never needs Lambda or a scheduler.
//
// Resumability: the cycle is request-scoped (a Lambda invocation can be
// interrupted mid-batch). cycle.RunBillingCycle's first idempotency layer
// (billing_runs UNIQUE(account, period) ON CONFLICT DO NOTHING) makes a
// re-fire charge ONLY the accounts that hadn't completed — completed accounts
// already have their run row and are skipped. The second layer (deterministic
// Stripe Idempotency-Keys) defends the Stripe calls themselves.
//
// Period window: each account closes on its OWN billing period, anchored to the
// day-of-month it bound its first credit card (activated_at, migration 025 / ADR
// 0005) — NOT the UTC calendar month and NOT the signup date. The anchor is a
// billing event billing-engine already owns, so the driver derives every window
// in-process from ms_billing.accounts.activated_at with NO cross-schema read into
// ms_account: it lists the card-bound accounts, derives each one's anchor day,
// and closes THAT account's just-ended anchored period (billingperiod.
// AnchoredJustClosed). Because each account's close day differs, the batch can no
// longer share a single window; the window is computed per account inside the
// loop. Processing is idempotent (billing_runs UNIQUE(account, period) +
// deterministic Stripe keys), so re-firing on any day only charges periods that
// have actually closed and are not yet invoiced — the driver can run daily
// (EventBridge, once provisioned) or as a local one-shot without double-charging.
//
// The allowance netted off each account's arrears is the plans' 用量減免 (PR-4),
// read per account via cycle.Service.UsageAllowanceMicros — see runCycle.
//
// Spec: docs-temp/milestone-d-meter/design.md §4 Axis 4 / §5 / §6 (PR #6) and
// mirrorstack-docs/adr/0005-billing-period-anchor.md.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-lambda-go/lambda"
	"github.com/google/uuid"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mirrorstack-ai/billing-engine/internal/account/billing"
	"github.com/mirrorstack-ai/billing-engine/internal/account/budget"
	"github.com/mirrorstack-ai/billing-engine/internal/account/credit"
	"github.com/mirrorstack-ai/billing-engine/internal/account/credit/rollout"
	"github.com/mirrorstack-ai/billing-engine/internal/account/cycle"
	"github.com/mirrorstack-ai/billing-engine/internal/account/intentcutover"
	"github.com/mirrorstack-ai/billing-engine/internal/account/legacyrestamp"
	"github.com/mirrorstack-ai/billing-engine/internal/account/platformfunded"
	"github.com/mirrorstack-ai/billing-engine/internal/account/standing"
	"github.com/mirrorstack-ai/billing-engine/internal/account/usage"
	"github.com/mirrorstack-ai/billing-engine/internal/billingperiod"
	"github.com/mirrorstack-ai/billing-engine/internal/shared/config"
	billingstripe "github.com/mirrorstack-ai/billing-engine/internal/shared/stripe"
)

// The per-account usage allowance netted off the arrears charge is the plans'
// 用量減免 (billing-engine#202 PR-4): Σ per app of min(the plan's
// UsageAllowanceMicros, module usage + 部署用量), none inside the creation
// grace — read per account through cycle.Service.UsageAllowanceMicros, the
// same function the bill shows. Unwired (tests) it is 0, the pre-PR-4 posture.

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
	restampConfig, err := legacyrestamp.ParseEnvironment(
		legacyrestamp.Environment{
			RestampMode: os.Getenv(legacyrestamp.EnvRestampMode),
			Master:      os.Getenv(legacyrestamp.EnvMaster),
			WorkerMode:  os.Getenv(legacyrestamp.EnvWorkerMode),
			WorkerBPS:   os.Getenv(legacyrestamp.EnvWorkerBPS),
			CoreSHA:     os.Getenv(legacyrestamp.EnvCoreSHA),
			BillingSHA:  os.Getenv(legacyrestamp.EnvBillingSHA),
		},
	)
	if err != nil {
		slog.Error("legacy standing restamp configuration rejected", "error", err)
		os.Exit(1)
	}
	if restampConfig.Enabled {
		runner := buildLegacyRestampRunner()
		if config.IsLambda() {
			lambda.Start(legacyRestampHandler(runner, restampConfig))
			return
		}
		if err := runAllLegacyRestampPages(
			context.Background(),
			runner,
			restampConfig,
		); err != nil {
			os.Exit(1)
		}
		return
	}

	svc := buildService()

	if config.IsLambda() {
		lambda.Start(handler(svc))
		return
	}

	// Local one-shot run: close every card-bound account's just-ended anchored
	// period as of now, sweep the creation-proration grace queue, then sweep the
	// per-module overage grace queue (Leg 1), then exit. No HTTP listener — the
	// dev cycle is a single batch.
	at := time.Now().UTC()
	runOrgAttachSweep(context.Background(), svc, at)
	runPlanChangeApply(context.Background(), svc, at)
	res := runCycle(context.Background(), svc, at)
	// Proration runs BEFORE the overage sweep. A Stripe creation charge resolves
	// its co-created overage on the combined invoice; a wallet creation charge
	// arms the app guard without resolving those timers, so Leg 1 stops deferring
	// them and charges their overage separately.
	sweepFailed := runProrationSweep(context.Background(), svc, at)
	runOverageSweep(context.Background(), svc, at, &res)
	runDomainSweep(context.Background(), svc, at, &res)
	runPlanChangeSweep(context.Background(), svc, at, &res)
	slog.Info("billing-cycle local run complete", res.summary()...)
	if res.Failed > 0 || sweepFailed {
		os.Exit(1)
	}
}

type legacyRestampRunner interface {
	RunPage(context.Context, uuid.UUID) (legacyrestamp.Result, error)
}

func buildLegacyRestampRunner() legacyRestampRunner {
	pool := config.MustPgxPool()
	// Intentionally fresh and wallet-disabled: GetServiceStatus evaluates only
	// legacy card/invoice standing even if an account's stale billing_mode still
	// says credits. NotifyOwner performs the existing idempotent status+POST.
	legacyStatus := billing.NewService(billing.NewStore(pool), nil, "").
		WithPlatformOrgs(platformfunded.FromProcessEnv()).
		WithPlatformUsers(platformfunded.UsersFromProcessEnv())
	notifier := standing.NewNotifierFromEnvWithStatus(
		pool,
		legacyStatus,
		slog.Default(),
	)
	return legacyrestamp.NewRunner(
		legacyrestamp.NewSource(pool),
		notifier,
		legacyrestamp.DefaultPageSize,
		legacyrestamp.DefaultConcurrency,
	)
}

type legacyRestampRequest struct {
	AfterAccountID string `json:"after_account_id"`
}

type legacyRestampResponse struct {
	Complete           bool   `json:"complete"`
	NextAfterAccountID string `json:"next_after_account_id"`
	Attempted          int    `json:"attempted"`
	Succeeded          int    `json:"succeeded"`
	Failed             int    `json:"failed"`
	Blocked            int    `json:"blocked"`
	TotalOwners        int64  `json:"total_owners"`
	CoreManifestSHA    string `json:"core_manifest_sha"`
	BillingEngineSHA   string `json:"billing_engine_sha"`
}

func legacyRestampHandler(
	runner legacyRestampRunner,
	cfg legacyrestamp.Config,
) func(context.Context, legacyRestampRequest) (legacyRestampResponse, error) {
	return func(
		ctx context.Context,
		request legacyRestampRequest,
	) (legacyRestampResponse, error) {
		after, err := parseLegacyRestampCursor(request.AfterAccountID)
		if err != nil {
			return legacyRestampResponse{}, err
		}
		result, err := runLegacyRestampPage(ctx, runner, cfg, after)
		return legacyRestampResponse{
			Complete:           result.Complete,
			NextAfterAccountID: result.NextCursor,
			Attempted:          result.Scanned,
			Succeeded:          result.Delivered,
			Failed:             result.Failed,
			Blocked:            result.Blocked,
			TotalOwners:        result.TotalOwners,
			CoreManifestSHA:    cfg.CoreSHA,
			BillingEngineSHA:   cfg.BillingSHA,
		}, err
	}
}

func parseLegacyRestampCursor(raw string) (uuid.UUID, error) {
	if raw == "" {
		return uuid.Nil, nil
	}
	cursor, err := uuid.Parse(raw)
	if err != nil || cursor == uuid.Nil || cursor.String() != raw {
		return uuid.Nil, billing.InvalidInput(
			"after_account_id must be empty or a canonical non-zero UUID",
		)
	}
	return cursor, nil
}

func runAllLegacyRestampPages(
	ctx context.Context,
	runner legacyRestampRunner,
	cfg legacyrestamp.Config,
) error {
	after := uuid.Nil
	var (
		expectedTotal int64 = -1
		succeeded     int64
	)
	for {
		result, err := runLegacyRestampPage(ctx, runner, cfg, after)
		if err != nil {
			return err
		}
		if expectedTotal == -1 {
			expectedTotal = result.TotalOwners
		}
		if result.TotalOwners != expectedTotal {
			return fmt.Errorf(
				"legacy restamp owner count changed from %d to %d; restart at empty cursor",
				expectedTotal,
				result.TotalOwners,
			)
		}
		succeeded += int64(result.Delivered)
		if result.Complete {
			if succeeded != expectedTotal {
				return fmt.Errorf(
					"legacy restamp completed %d owners, expected %d; restart at empty cursor",
					succeeded,
					expectedTotal,
				)
			}
			return nil
		}
		next, err := parseLegacyRestampCursor(result.NextCursor)
		if err != nil {
			return err
		}
		after = next
	}
}

func runLegacyRestampPage(
	ctx context.Context,
	runner legacyRestampRunner,
	cfg legacyrestamp.Config,
	after uuid.UUID,
) (legacyrestamp.Result, error) {
	result, err := runner.RunPage(ctx, after)
	log := slog.InfoContext
	if err != nil {
		log = slog.ErrorContext
	}
	log(
		ctx,
		"legacy standing restamp page result",
		"core_manifest_sha", cfg.CoreSHA,
		"billing_engine_sha", cfg.BillingSHA,
		"complete", result.Complete,
		"total_owners", result.TotalOwners,
		"pages", result.Pages,
		"scanned", result.Scanned,
		"delivered", result.Delivered,
		"blocked", result.Blocked,
		"failed", result.Failed,
		"error", err,
	)
	return result, err
}

// runProrationSweep charges the creation-period base for every app that has
// survived the grace window as of `at` (the second leg of the cycle job,
// alongside the per-account boundary loop). Reports whether any per-app charge
// failed so the caller can set a non-zero exit code; a failure is retried on the
// next sweep and never aborts the batch. Logged here so both transports share
// the shape.
func runProrationSweep(ctx context.Context, svc *cycle.Service, at time.Time) bool {
	sweep, err := svc.SweepCreationProrations(ctx, at)
	if err != nil {
		slog.ErrorContext(ctx, "creation-proration sweep failed", "as_of", at, "error", err)
		return true
	}
	slog.InfoContext(ctx, "creation-proration sweep complete",
		"as_of", at, "pending", sweep.Pending, "charged", sweep.Charged,
		"skipped", sweep.Skipped, "failed", sweep.Failed)
	return sweep.Failed > 0
}

// buildService wires the pgxpool + Stripe client into the cycle Service. The
// Stripe secret is required (the charge leg cannot run without it).
func buildService() *cycle.Service {
	pool := config.MustPgxPool()
	candidate := rollout.FromEnv(rollout.ComponentWorker, true)
	schemaReady := false
	if candidate.Active() {
		ready, err := config.CreditRuntimeSchemaReady(context.Background(), pool)
		if err != nil {
			slog.Error("credit runtime schema probe failed", "error", err)
			os.Exit(1)
		}
		schemaReady = ready
	}
	policy := rollout.FromEnv(rollout.ComponentWorker, schemaReady)
	controller := rollout.NewController(policy, rollout.NewReporter(os.Stdout))
	walletEnabled := policy.Active()
	creditAccess := func(accountID uuid.UUID) bool {
		return controller.Decide(accountID).Enforced()
	}

	stripeKey := config.MustEnv("STRIPE_SECRET_KEY")
	svc := cycle.NewService(cycle.NewStore(pool), billingstripe.NewClient(stripeKey)).
		WithDemeritCloser(budget.NewStore(pool)).
		// 用量減免 (PR-4): the bill's own per-app deduction, netted at the boundary.
		WithUsageAllowance(usage.NewService(usage.NewStore(pool))).
		WithCreditWallet(walletEnabled).
		WithCreditRollout(controller)
	coordinator := credit.NewCoordinatorIfReady(
		walletEnabled && controller.Mode() == rollout.ModeEnforce,
		func() *credit.Coordinator {
			counter, err := credit.NewCounter(os.Getenv("REDIS_URL"))
			if err != nil {
				slog.Error("credit estimate cache unavailable; boundary live projection fallback remains active", "error", err)
			}
			standingStore := billing.NewStore(pool)
			projection := usage.NewService(usage.NewStoreWithCreditAccess(
				pool,
				rollout.ReadOnlySelectedAccess(controller),
			))
			coordinator := credit.NewCoordinator(counter, standingStore, projection, nil)
			autoTopUpExecutor := intentcutover.MustStandardAutoTopUp(pool, stripeKey).WithSettlementObserver(coordinator)
			coordinator.WithAutoTopUpTrigger(credit.AutoTopUpTriggerFunc(
				func(ctx context.Context, accountID uuid.UUID, projectedChargeMicros int64) (credit.AutoTopUpTriggerResult, error) {
					result, err := autoTopUpExecutor.Trigger(ctx, accountID, projectedChargeMicros)
					return credit.AutoTopUpTriggerResult{
						Attempted:  result.Triggered,
						NewAttempt: result.NewAttempt,
						Terminal:   result.Status == "settled" || result.Status == "failed",
					}, err
				},
			))

			standingSvc := billing.NewService(standingStore, nil, "").
				WithPlatformOrgs(platformfunded.FromProcessEnv()).
				WithPlatformUsers(platformfunded.UsersFromProcessEnv()).
				WithCreditWallet(true).
				WithCreditAccess(creditAccess).
				WithCreditCoordinator(rollout.NewGate(controller, nil, coordinator), coordinator)
			notifier := standing.NewNotifierFromEnvWithStatus(pool, standingSvc, slog.Default())
			if notifier.Enabled() {
				coordinator.WithNotifier(notifier)
			}
			return coordinator
		})
	if coordinator != nil {
		svc.WithBoundaryEstimateReconciler(coordinator).
			WithWalletMutationObserver(coordinator)
	}
	svc = withIntentCutover(svc, pool, os.Getenv(intentCutoverEnv))
	if err := cutoverWiringDecision(svc.IntentProposerArmed()); err != nil {
		slog.Error("this worker cannot bill anyone: every charge leg proposes and no proposer is installed; refusing to start",
			"env", intentCutoverEnv,
			"needs", intentCutoverArmed,
			"why", "no charge leg has a collector left (boundary, domain, module overage, "+
				"creation proration); an unarmed worker bills nobody",
			"incident", "core-v2#1400 — unarmed, the boundary leg panicked on 100% of runs from the 2026-09-10 anchor",
			"error", err.Error())
		os.Exit(1)
	}
	return svc
}

// errNoProposerNoCollector is the refusal a worker makes when it is wired to
// bill nobody.
var errNoProposerNoCollector = errors.New(
	"no intent proposer installed and no legacy collector remains")

// cutoverWiringDecision is the second half of the owner's 2026-09-12 decision
// on core-v2#1400, as a pure function so it is tested rather than reasoned
// about — the same shape, and for the same reason, as intentCutoverDecision.
//
// 🔴 REFUSE AT DEPLOY, NOT AT THE PERIOD BOUNDARY.
//
// withIntentCutover's contract used to be "arm the seam, or leave the service
// on the legacy collecting path". There is no legacy collecting path left: the
// boundary, domain, overage and creation-proration legs each deleted theirs, so
// an unarmed worker is not the old behaviour — it is a billing worker that
// cannot bill, and every leg says so only when a candidate reaches it.
//
// That difference is a month wide. The legs are swept daily, but a boundary
// falls due once per account per period, so this deployment ran green from the
// cutover until the 2026-09-10 anchor and then failed on 100% of runs for two
// days before anyone read it. One log line at deploy is the same information,
// a month earlier, addressed to the person who can act on it.
//
// It refuses rather than degrading for the reason errUnrecognisedCutoverFlag
// gives: a wrong belief about whether money is moving is worse than a worker
// that will not start. Arming the flag is a money-rail decision with its own
// unmet preconditions (an evidence signing key, and cmd/intent-executor still
// refusing to start while legacy money paths remain) — this refusal states the
// requirement, and deliberately does not satisfy it.
//
// The legacy standing-restamp mode returns before buildService and is
// unaffected: it moves no money and needs no proposer.
func cutoverWiringDecision(proposerArmed bool) error {
	if proposerArmed {
		return nil
	}
	return errNoProposerNoCollector
}

// intentCutoverEnv arms the intent cutover for every leg that has one.
//
// It must be set to the literal string below. A flag whose truthiness is
// inferred from "1", "true" or "yes" would let a typo in a deploy
// template stop this worker collecting, and a worker that proposes
// collects nothing at all.
const (
	intentCutoverEnv   = intentcutover.Env
	intentCutoverArmed = intentcutover.Armed
)

// withIntentCutover attaches the proposer seam.
//
// It returns the service unchanged when the flag is unset, which is NOT
// "the legacy collecting path" any more — no leg has one. buildService
// refuses to start on that service; see cutoverWiringDecision.
//
// 🔴 Arming this STOPS THIS WORKER COLLECTING FOR NEW CHARGES. A
// cut-over leg derives the same amount, seals it as an intent, stores it
// and returns — and cmd/intent-executor, which holds the only write
// port, refuses to start while any legacy money path remains. Nothing
// downstream picks the intent up yet. So the flag's effect today is a
// revenue stop, not a migration, and it exists to make the seam
// REACHABLE rather than to be switched on.
//
// ⚠️ It is NOT "this worker collects nothing", and the difference is
// load-bearing. Each leg takes its durable arming claim BEFORE the
// proposer branch, and each leg's crash-recovery path runs BEFORE that
// claim (domain_charges.go:100, overage.go:262). A row armed by a
// legacy run that left a draft or finalized invoice at the provider is
// therefore still completed after this flag is set.
//
// That is deliberate. Abandoning a finalized invoice would strand a
// charge the customer can see and nobody can finish or prove. The
// exception drains: once no row carries an unresolved charge-attempt
// marker, the recovery path has nothing left to complete —
// scripts/legacy-drop-preconditions.sql asks production exactly that
// question, and it is one of the preconditions for deleting the
// collectors.
//
// Until 2026-08-30 WithIntentProposer had no non-test caller at all: the
// cutover branch in every leg was unreachable in production, and the two
// legs described as "cut over" could not propose anything on a
// deployed worker. That is the failure this function exists to make
// impossible to repeat — the arming path is now exercised by a test
// rather than asserted in a comment.
func withIntentCutover(svc *cycle.Service, pool *pgxpool.Pool, flag string) *cycle.Service {
	// The ONE contract (internal/account/intentcutover), shared with
	// cmd/account-api: the flag from the argument, every key from the
	// environment.
	getenv := func(name string) string {
		if name == intentcutover.Env {
			return flag
		}
		return os.Getenv(name)
	}
	p, armed, err := intentcutover.Arm(pool, getenv, func() time.Time { return time.Now().UTC() })
	if err != nil {
		var ae *intentcutover.ArmError
		if errors.As(err, &ae) && ae.Stage == "flag" {
			slog.Error("intent cutover flag is not a recognised value; refusing to start",
				"env", intentCutoverEnv, "error", ae.Err)
			os.Exit(1)
		}
		needs := intentCutoverEnv
		if errors.As(err, &ae) {
			needs = ae.Needs
		}
		slog.Error("intent cutover is armed but "+err.Error()+"; refusing to start",
			"env", intentCutoverEnv,
			"needs", needs,
			"why", "docs/DESIGN.md INV-014: an evidence record is a side effect of the money moving, not a report")
		os.Exit(1)
	}
	if !armed {
		return svc
	}
	slog.Warn("INTENT CUTOVER ARMED — cut-over legs will propose sealed intents instead of charging",
		"env", intentCutoverEnv,
		"evidence_key", true,
		"exception", "in-flight legacy charges are still completed by each leg's crash-recovery path")
	return svc.WithIntentProposer(p)
}

// errUnrecognisedCutoverFlag refuses a flag that is neither unset nor the
// exact armed value.
//
// It refuses rather than defaulting to legacy on purpose. Defaulting
// would make "BILLING_CYCLE_INTENT_CUTOVER=true" silently collect from
// customers while an operator believed the worker was only proposing,
// and a wrong belief about whether money is moving is worse than a
// worker that will not start.
var errUnrecognisedCutoverFlag = intentcutover.ErrUnrecognisedFlag

// intentCutoverDecision is the whole policy, as a pure function, so the
// arming path can be exercised by a test instead of reasoned about. It lives
// in internal/account/intentcutover so cmd/account-api applies the same one.
func intentCutoverDecision(flag string) (arm bool, err error) {
	return intentcutover.Decision(flag)
}

// handler is the Lambda entrypoint for an EventBridge-scheduled invocation. The
// CloudWatchEvent carries no window (the scheduler fires on a cron); the handler
// closes each card-bound account's just-ended ANCHORED period as of the event
// time. Firing daily is idempotent — an account is only charged on/after its own
// close day, and never twice for the same period.
func handler(svc *cycle.Service) func(context.Context, events.CloudWatchEvent) error {
	return func(ctx context.Context, ev events.CloudWatchEvent) error {
		at := ev.Time
		if at.IsZero() {
			at = time.Now().UTC()
		}
		runOrgAttachSweep(ctx, svc, at.UTC())
		runPlanChangeApply(ctx, svc, at.UTC())
		res := runCycle(ctx, svc, at.UTC())
		// Proration runs BEFORE the overage sweep (see main): Stripe creations
		// resolve co-created overage on their combined invoice; wallet creations
		// arm the guard so Leg 1 charges that overage separately.
		runProrationSweep(ctx, svc, at.UTC())
		runOverageSweep(ctx, svc, at.UTC(), &res)
		runDomainSweep(ctx, svc, at.UTC(), &res)
		runPlanChangeSweep(ctx, svc, at.UTC(), &res)
		slog.InfoContext(ctx, "billing-cycle lambda run complete", res.summary()...)
		// A per-account charge failure (or a per-app proration failure) is recorded
		// (billing_runs status='failed')
		// and does NOT fail the batch — the next cycle retries it. The handler
		// returns nil so EventBridge doesn't replay the whole batch, which also
		// means the Lambda error count stays 0. The summary above is what says
		// an account was not billed: see cycleResult.summary.
		return nil
	}
}

// cycleResult tallies a batch run for logging / exit code.
type cycleResult struct {
	AsOf                  time.Time // the run's evaluation instant (UTC)
	Activated             int       // card-bound accounts considered
	RolledUp              int       // accounts whose just-closed window had usage (rolled up)
	Processed             int       // accounts processed in the charge phase
	Charged               int
	SkippedNoPM           int
	ZeroArrears           int
	AlreadyRun            int
	FailedRuns            int // per-account charge runs that ended status='failed'
	Failed                int // errors (rollup error, charge error, or list error)
	UnactivatedCandidates int // card-less accounts considered for rollup only
	UnactivatedRolledUp   int // card-less accounts whose calendar-month rollup completed
	UnactivatedFailed     int // card-less list or per-account rollup errors
	// UnpricedCustomMetrics totals RollupSummary.UnpricedCustomMetrics across
	// every rollup this run made (card-bound and card-less): distinct (module,
	// metric, module_version) custom lines per account that billed 0 for want of
	// any price (billing-engine#121). Each is also logged where it was rolled up.
	UnpricedCustomMetrics int
	// SetAsideLines totals RollupSummary.SetAsideLines across every rollup of
	// this run: usage lines stored at 0 with the set_aside mark.
	SetAsideLines int
	// failedAccounts holds each account whose close failed in this run, once,
	// however many of its steps failed. Its size is failed_accounts in the run
	// summary. Written only through failAccount.
	failedAccounts map[uuid.UUID]struct{}
	// ListFailed is 1 when a list of accounts could not be read. Nobody on that
	// list was looked at, so no other number of the run can show it.
	ListFailed int
	// SkippedPrepaid / SkippedCeiling count accounts whose usage was kept but not
	// charged: the account is prepaid or went over its credit limit, or the
	// amount is above its spend ceiling.
	SkippedPrepaid int
	SkippedCeiling int

	// Mid-period per-module overage grace sweep (migration 033, Leg 1).
	OverageCandidates int // install timers past their grace window this sweep evaluated
	OverageCharged    int // "over" installs whose overage was invoiced mid-period
	OverageSkipped    int // evaluated but not charged (resolved-included / no PM / 0 cents)
	OverageFailed     int // per-timer overage-charge errors (counted, never abort)

	// Mid-period custom-domain activation-period sweep (migration 047).
	DomainCandidates int // live unresolved domains activated by this sweep instant
	DomainCharged    int // activation-period prorations invoiced this sweep
	DomainSkipped    int // resolved without charge or transiently skipped
	DomainFailed     int // per-domain errors (counted, never abort)

	// Plan-change reconciler (migration 076): upgrades whose money steps did
	// not all commit when they were requested.
	PlanChangeCandidates int // pending upgrades this sweep evaluated
	PlanChangeSettled    int // finished this sweep
	PlanChangeSkipped    int // still pending (no usable card yet)
	PlanChangeFailed     int // per-change errors (counted, never abort)
}

// failAccount counts one failed step of one account.
func (r *cycleResult) failAccount(accountID uuid.UUID) {
	if r.failedAccounts == nil {
		r.failedAccounts = make(map[uuid.UUID]struct{})
	}
	r.failedAccounts[accountID] = struct{}{}
	r.Failed++
}

// summary is the run-summary log line's fields, one list for the Lambda and the
// local run. Every field is always written, 0 included, so a log metric filter
// can read it by name and a healthy run differs from a missing one. The two an
// alarm reads are failed, which covers failed_accounts and list_failed, and
// set_aside_lines.
func (r *cycleResult) summary() []any {
	return []any{
		"as_of", r.AsOf,
		"activated", r.Activated, "rolled_up", r.RolledUp, "processed", r.Processed, "charged", r.Charged,
		"skipped_no_pm", r.SkippedNoPM, "zero_arrears", r.ZeroArrears,
		"already_run", r.AlreadyRun, "failed_runs", r.FailedRuns, "failed", r.Failed,
		"failed_accounts", len(r.failedAccounts), "list_failed", r.ListFailed,
		"skipped_prepaid", r.SkippedPrepaid, "skipped_ceiling", r.SkippedCeiling,
		"unactivated_candidates", r.UnactivatedCandidates, "unactivated_rolled_up", r.UnactivatedRolledUp,
		"unactivated_failed", r.UnactivatedFailed,
		"unpriced_custom_metrics", r.UnpricedCustomMetrics, "set_aside_lines", r.SetAsideLines,
		"overage_candidates", r.OverageCandidates, "overage_charged", r.OverageCharged,
		"overage_skipped", r.OverageSkipped, "overage_failed", r.OverageFailed,
		"domain_candidates", r.DomainCandidates, "domain_charged", r.DomainCharged,
		"domain_skipped", r.DomainSkipped, "domain_failed", r.DomainFailed,
	}
}

// runCycle closes every card-bound account's just-ended ANCHORED period as of
// `at`. Each account has its own card-binding anchor day, so the window is
// derived PER ACCOUNT inside the loop — the batch cannot share one window under
// anchoring. Per account:
//
//  1. window = AnchoredJustClosed(at, anchorDay), straddle-clamped so the FIRST
//     anchored run after cutover never overlaps the last calendar-month period
//     (start := max(anchoredStart, lastClosedPeriodEnd)).
//  2. Rollup — price the window's raw usage_events into usage_aggregates. An
//     account whose just-closed window had NO usage produces no aggregates and
//     is skipped (no billing_run) UNLESS it has live ms_billing.apps roster
//     rows created before the new period opened — base-fee v1 still owes the
//     NEW period's advance base at this boundary, so the charge phase runs
//     anyway. A no-usage account with no such apps (pre-backfill, or apps
//     created inside the new period whose base RegisterApp's proration leg
//     already owns) keeps the historical skip.
//  3. Charge — RunBillingCycle nets arrears and charges. Idempotent: a re-fire
//     only charges periods without a successful (invoiced) run; billing_runs
//     reclaims non-terminal rows.
//
// A single account's error is logged + counted but never aborts the batch.
func runCycle(ctx context.Context, svc *cycle.Service, at time.Time) cycleResult {
	res := cycleResult{AsOf: at}
	processed := make(map[uuid.UUID]bool)

	accounts, err := svc.ActivatedAccounts(ctx)
	if err != nil {
		slog.ErrorContext(ctx, "list activated accounts failed", "error", err)
		res.ListFailed = 1
		res.Failed++
		return res
	}
	res.Activated = len(accounts)

	for _, a := range accounts {
		processed[a.ID] = true
		anchorDay := billingperiod.AnchorDay(a.ActivatedAt)
		start, end := billingperiod.AnchoredJustClosed(at, anchorDay)

		// Cutover straddle-clamp: if the account's last closed period ended AFTER
		// this anchored window's start (the calendar→anchor transition month), start
		// the run at that end instead. This yields ONE clean bridge period with no
		// overlap, gap, or duplicate (account_id, period_start) key. A lookup error
		// is non-fatal — proceed unclamped (the UNIQUE key still prevents a dup).
		if lastEnd, found, err := svc.LatestClosedPeriodEnd(ctx, a.ID); err != nil {
			slog.ErrorContext(ctx, "latest closed period lookup failed (proceeding unclamped)",
				"account_id", a.ID, "error", err)
		} else if found && start.Before(lastEnd) && lastEnd.Before(end) {
			start = lastEnd
		}

		// Phase 1 — rollup this account's window. No usage → no aggregates →
		// skip the charge (no billing_run for an empty period) UNLESS the
		// account has live apps on the ms_billing.apps roster created BEFORE
		// the new period opened (created_at < end): base-fee v1 bills the NEW
		// period's base fee in advance at this boundary even when the closed
		// period metered nothing. Pre-backfill accounts (empty roster) keep
		// the historical no-usage skip, and so does an account whose only
		// apps were created inside the new period — their base is the
		// RegisterApp proration leg's; they join at the NEXT boundary.
		summary, err := svc.RollupPeriod(ctx, a.ID, start, end)
		if err != nil {
			slog.ErrorContext(ctx, "rollup failed", "account_id", a.ID,
				"period_start", start, "period_end", end, "error", err)
			res.failAccount(a.ID)
			continue
		}
		res.UnpricedCustomMetrics += len(summary.UnpricedCustomMetrics)
		res.SetAsideLines += summary.SetAsideLines
		if len(summary.Aggregates) == 0 {
			hasApps, err := svc.AccountHasLiveApps(ctx, a.ID, end)
			if err != nil {
				slog.ErrorContext(ctx, "live app roster check failed", "account_id", a.ID, "error", err)
				res.failAccount(a.ID)
				continue
			}
			if !hasApps {
				hasDomains, err := svc.AccountHasLiveDomains(ctx, a.ID, end)
				if err != nil {
					slog.ErrorContext(ctx, "live custom-domain check failed", "account_id", a.ID, "error", err)
					res.failAccount(a.ID)
					continue
				}
				if !hasDomains {
					continue
				}
			}
		} else {
			res.RolledUp++
		}

		// The exposure pool's delinquency score moves at the close (migration
		// 085): once per account per boundary, before the charge so a failed
		// run still accounts the cycle. Its own error is logged and counted,
		// never fatal to the charge.
		if demerit, applied, err := svc.CloseDemerit(ctx, a.ID, end); err != nil {
			slog.ErrorContext(ctx, "demerit close transition failed", "account_id", a.ID, "period_end", end, "error", err)
			res.failAccount(a.ID)
		} else if applied {
			slog.InfoContext(ctx, "demerit close transition applied", "account_id", a.ID, "period_end", end, "demerit", demerit)
		}

		// Phase 2 — charge the just-closed window, netting the plans' 用量減免.
		// An allowance read error fails THIS account's run (retried next cycle)
		// rather than charging without the deduction.
		res.Processed++
		allowanceMicros, err := svc.UsageAllowanceMicros(ctx, a.ID, start, end)
		if err != nil {
			slog.ErrorContext(ctx, "usage allowance read failed; not charging without it",
				"account_id", a.ID, "period_start", start, "period_end", end, "error", err)
			res.FailedRuns++
			res.failAccount(a.ID)
			continue
		}
		chargeSummary, err := svc.RunBillingCycle(ctx, a.ID, start, end, allowanceMicros)
		if err != nil {
			// A charge error already marked the run 'failed' (auditable, retried
			// next cycle). Count it as both a failed run and a batch error so the
			// exit code is non-zero, but never abort the batch.
			slog.ErrorContext(ctx, "account billing cycle failed",
				"account_id", a.ID, "period_start", start, "period_end", end, "error", err)
			res.FailedRuns++
			res.failAccount(a.ID)
			continue
		}
		tally(&res, a.ID, chargeSummary)
	}
	runUnactivatedRollup(ctx, svc, at, processed, &res)
	return res
}

// unactivatedRoller is deliberately NARROW: it exposes rollup and nothing else.
// The rollup-only phase for card-less accounts is handed this interface rather
// than *cycle.Service so that charging one of these accounts is a COMPILE ERROR,
// not a code-review promise. Do not widen it.
type unactivatedRoller interface {
	UnactivatedAccountsWithUsage(ctx context.Context, periodStart, periodEnd time.Time) ([]uuid.UUID, error)
	RollupPeriod(ctx context.Context, accountID uuid.UUID, periodStart, periodEnd time.Time) (*cycle.RollupSummary, error)
}

// runUnactivatedRollup uses the calendar month because AccountAnchorDay falls
// back to DefaultAnchorDay while activated_at is NULL, so aggregate writes must
// match the windows reads already request. After card binding, runCycle's
// existing straddle-clamp bridges calendar→anchor as it does for cutover 025.
func runUnactivatedRollup(ctx context.Context, svc unactivatedRoller, at time.Time, skip map[uuid.UUID]bool, res *cycleResult) {
	start, end := billingperiod.AnchoredJustClosed(at, billingperiod.DefaultAnchorDay)
	accounts, err := svc.UnactivatedAccountsWithUsage(ctx, start, end)
	if err != nil {
		slog.ErrorContext(ctx, "list unactivated accounts with usage failed", "error", err)
		res.ListFailed = 1
		res.UnactivatedFailed++
		res.Failed++
		return
	}
	res.UnactivatedCandidates = len(accounts)
	for _, accountID := range accounts {
		if skip[accountID] {
			continue
		}
		summary, err := svc.RollupPeriod(ctx, accountID, start, end)
		if err != nil {
			slog.ErrorContext(ctx, "unactivated account rollup failed", "account_id", accountID,
				"period_start", start, "period_end", end, "error", err)
			res.UnactivatedFailed++
			res.failAccount(accountID)
			continue
		}
		res.UnpricedCustomMetrics += len(summary.UnpricedCustomMetrics)
		res.SetAsideLines += summary.SetAsideLines
		res.UnactivatedRolledUp++
	}
}

// runOrgAttachSweep runs before runCycle. The placement does not change which
// period recovered events bill: the attach clamp puts them in the account's
// currently open window, the first period that closes after designation.
func runOrgAttachSweep(ctx context.Context, svc *cycle.Service, at time.Time) {
	summary, err := svc.SweepUnattachedOrgUsage(ctx)
	if err != nil {
		slog.ErrorContext(ctx, "org usage attach sweep failed", "as_of", at, "error", err)
		return
	}
	slog.InfoContext(ctx, "org usage attach sweep complete", "as_of", at,
		"orgs", summary.Orgs, "swept", summary.Swept, "attached_apps", summary.AttachedApps,
		"repointed_events", summary.RepointedEvents, "failed", summary.Failed)
}

// runOverageSweep runs Leg 1's per-module overage grace sweep as of `at`. A
// single timer's error is logged + counted inside the sweep but never aborts the
// batch (the next sweep retries it through the same deterministic Stripe keys).
func runOverageSweep(ctx context.Context, svc *cycle.Service, at time.Time, res *cycleResult) {
	sweep, err := svc.SweepModuleOverage(ctx, at)
	if err != nil {
		slog.ErrorContext(ctx, "module overage sweep failed", "as_of", at, "error", err)
		res.Failed++
		return
	}
	res.OverageCandidates = sweep.Pending
	res.OverageCharged = sweep.Charged
	// "Skipped" folds the resolved-as-included verdicts and the transient no-PM /
	// zero-cent skips — everything evaluated but not charged this sweep.
	res.OverageSkipped = sweep.Included + sweep.Skipped
	res.OverageFailed = sweep.Failed
	res.Failed += sweep.Failed
	slog.InfoContext(ctx, "module overage sweep complete",
		"as_of", at, "pending", sweep.Pending, "charged", sweep.Charged,
		"included", sweep.Included, "skipped", sweep.Skipped, "failed", sweep.Failed)
}

// runDomainSweep runs the activation-period custom-domain charge sweep after
// the module-overage sweep. Each domain is independently resumable through its
// deterministic Stripe keys and durable charge-attempt marker.
func runDomainSweep(ctx context.Context, svc *cycle.Service, at time.Time, res *cycleResult) {
	sweep, err := svc.SweepDomainCharges(ctx, at)
	if err != nil {
		slog.ErrorContext(ctx, "custom-domain sweep failed", "as_of", at, "error", err)
		res.Failed++
		return
	}
	res.DomainCandidates = sweep.Pending
	res.DomainCharged = sweep.Charged
	res.DomainSkipped = sweep.Resolved + sweep.Skipped
	res.DomainFailed = sweep.Failed
	res.Failed += sweep.Failed
	slog.InfoContext(ctx, "custom-domain sweep complete",
		"as_of", at, "pending", sweep.Pending, "charged", sweep.Charged,
		"resolved", sweep.Resolved, "skipped", sweep.Skipped, "failed", sweep.Failed)
}

// runPlanChangeApply moves every due scheduled downgrade onto its plan BEFORE
// the charge phase, on every account — including the ones runCycle never
// hands to RunBillingCycle (an account whose only apps are in their creation
// grace), whose downgrade would otherwise land a period late. RunBillingCycle
// re-applies its own account's as the belt.
func runPlanChangeApply(ctx context.Context, svc *cycle.Service, at time.Time) {
	applied, cancelled, err := svc.ApplyDuePlanChanges(ctx, at)
	if err != nil {
		slog.ErrorContext(ctx, "plan-change apply failed", "as_of", at, "error", err)
		return
	}
	slog.InfoContext(ctx, "plan-change apply complete", "as_of", at, "applied", applied, "cancelled", cancelled)
}

// runPlanChangeSweep finishes every pending plan upgrade after the other
// sweeps: a crash between an upgrade's wallet draw and its card seal, or a
// card that vanished in between, leaves a pending ledger row and this is
// what completes it. Each change is independently resumable against its row.
func runPlanChangeSweep(ctx context.Context, svc *cycle.Service, at time.Time, res *cycleResult) {
	sweep, err := svc.SweepPendingPlanChanges(ctx, at)
	if err != nil {
		slog.ErrorContext(ctx, "plan-change sweep failed", "as_of", at, "error", err)
		res.Failed++
		return
	}
	res.PlanChangeCandidates = sweep.Pending
	res.PlanChangeSettled = sweep.Settled
	res.PlanChangeSkipped = sweep.Skipped
	res.PlanChangeFailed = sweep.Failed
	res.Failed += sweep.Failed
	slog.InfoContext(ctx, "plan-change sweep complete",
		"as_of", at, "pending", sweep.Pending, "settled", sweep.Settled,
		"skipped", sweep.Skipped, "failed", sweep.Failed)
}

// tally classifies one account's charge summary for the run totals + a
// per-account info log. RunBillingCycle returns (nil, err) on a charge failure
// — that path is counted in runCycle, not here — but the RunStatusFailed case is
// covered so the classification is total even if the contract later returns a
// non-nil summary alongside the error.
func tally(res *cycleResult, accountID uuid.UUID, s *cycle.ChargeSummary) {
	switch {
	case !s.FirstRun:
		res.AlreadyRun++
	case s.Status == cycle.RunStatusSkippedNoPM:
		res.SkippedNoPM++
	case s.Status == cycle.RunStatusSkippedPrepaid:
		res.SkippedPrepaid++
	case s.Status == cycle.RunStatusSkippedCeiling:
		res.SkippedCeiling++
	case s.Status == cycle.RunStatusFailed:
		res.FailedRuns++
		res.failAccount(accountID)
	case s.Status == cycle.RunStatusInvoiced && s.ChargedCents == 0:
		// Nothing was actually invoiced: usage arrears AND advance base both 0
		// (ChargedCents, not ArrearsMicros — a base-only boundary invoice has
		// zero arrears but IS a real charge and must count as Charged below).
		res.ZeroArrears++
	case s.Status == cycle.RunStatusInvoiced:
		res.Charged++
	}
	slog.Info("account billing cycle",
		"account_id", accountID,
		"first_run", s.FirstRun,
		"status", string(s.Status),
		"arrears_micros", s.ArrearsMicros,
		"charged_cents", s.ChargedCents,
		"stripe_invoice_id", s.StripeInvoiceID)
}

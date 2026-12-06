package intentcutover

import (
	"errors"
	"log/slog"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mirrorstack-ai/billing-engine/internal/account/autotopup"
	"github.com/mirrorstack-ai/billing-engine/internal/account/creditledger"
	"github.com/mirrorstack-ai/billing-engine/internal/account/creditpurchase"
	"github.com/mirrorstack-ai/billing-engine/internal/intent/proposer"
	billingstripe "github.com/mirrorstack-ai/billing-engine/internal/shared/stripe"
)

// The two wallet-funding legs arm on their OWN flags, on top of Env.
//
// Env is not enough on its own, and reusing it would be wrong: production
// already sets it on account-api and billing-cycle for the plan-change and
// cycle legs (mirrorstack-infra stacks/billing.go), so routing these legs
// through it would arm them in production the moment this code deployed.
// Arming them is the owner's call, for two reasons the cycle legs do not have:
//
//   - credit purchase is synchronous: a proposing purchase returns no Stripe
//     client_secret, so the browser has to poll (creditpurchase.WithIntentProposer);
//   - a proposing auto top-up collects nothing, so a wallet does not refill
//     until the intent executor runs (autotopup.WithIntentProposer).
//
// A leg flag takes the same literal as Env and only means something when Env
// is armed as well: the leg proposes through the proposer Env builds. A leg
// flag set without Env refuses to start rather than quietly staying unarmed.
//
// 🔴 Where a leg flag may go (mirrorstack-infra stacks/billing.go): set it only
// on a function that also carries Env and the evidence signing key —
// accountAPIEnv, the clone account-api gets, and the cycle worker's env. NEVER
// put it in the shared apiEnv. billing-webhook-eventbridge reads apiEnv and
// builds its auto top-up executor through MustStandardAutoTopUp, so a leg flag
// there without Env and the key makes the Stripe event consumer refuse to
// start: Stripe events stop arriving, not just top-ups.
const (
	CreditPurchaseEnv = "BILLING_CREDIT_PURCHASE_INTENT_CUTOVER"
	AutoTopUpEnv      = "BILLING_AUTO_TOPUP_INTENT_CUTOVER"
)

// ErrLegWithoutCutover refuses a leg flag whose cutover is not armed.
var ErrLegWithoutCutover = errors.New("a leg intent cutover flag is set but " + Env + " is not armed")

// Leg decides whether the leg named by legEnv proposes, given the proposer Arm
// built for this deployment (nil when the cutover is unarmed). It returns the
// proposer the leg installs, or nil when the leg stays unarmed. Pure, so the
// decision is exercised by a test rather than reasoned about.
func Leg(getenv func(string) string, legEnv string, cutover *proposer.Proposer) (*proposer.Proposer, error) {
	arm, err := Decision(getenv(legEnv))
	if err != nil {
		return nil, &ArmError{Stage: "flag", Needs: legEnv, Err: err}
	}
	if !arm {
		return nil, nil
	}
	if cutover == nil {
		return nil, &ArmError{Stage: "the intent cutover is not armed", Needs: Env, Err: ErrLegWithoutCutover}
	}
	return cutover, nil
}

// legProposer is Leg for a binary that has not armed the cutover itself. An
// unset leg flag returns before Env or any key material is read, so a binary
// that does not opt in behaves exactly as it did before the flag existed.
func legProposer(pool *pgxpool.Pool, getenv func(string) string, legEnv string, now func() time.Time) (*proposer.Proposer, error) {
	if getenv(legEnv) == "" {
		return nil, nil
	}
	p, _, err := Arm(pool, getenv, now)
	if err != nil {
		return nil, err
	}
	return Leg(getenv, legEnv, p)
}

// StandardAutoTopUp is autotopup.NewStandardExecutor with this deployment's
// arming applied: it proposes through the intent rail only when AutoTopUpEnv
// and Env are both armed, and otherwise refuses every trigger exactly as the
// bare constructor does.
func StandardAutoTopUp(pool *pgxpool.Pool, stripeKey string, getenv func(string) string, now func() time.Time) (*autotopup.Executor, error) {
	p, err := legProposer(pool, getenv, AutoTopUpEnv, now)
	if err != nil {
		return nil, err
	}
	exec := autotopup.NewStandardExecutor(pool, stripeKey)
	if p != nil {
		exec.WithIntentProposer(p)
	}
	return exec, nil
}

// StandardCreditPurchase builds the manual credit purchase executor the way
// account-api serves it, armed only when CreditPurchaseEnv and Env are both
// armed. Unarmed, it still finishes a purchase already in front of the
// provider and refuses a fresh one (billing.StartCreditPurchase refuses before
// writing anything).
func StandardCreditPurchase(pool *pgxpool.Pool, stripeKey string, getenv func(string) string, now func() time.Time) (*creditpurchase.Executor, error) {
	p, err := legProposer(pool, getenv, CreditPurchaseEnv, now)
	if err != nil {
		return nil, err
	}
	exec := creditpurchase.NewExecutor(
		creditpurchase.NewStore(pool),
		creditledger.NewStore(pool),
		billingstripe.NewCreditPurchaseClient(stripeKey),
	)
	if p != nil {
		exec.WithIntentProposer(p)
	}
	return exec, nil
}

// MustStandardAutoTopUp is StandardAutoTopUp for a binary's startup, over the
// process environment: a misconfigured flag refuses to start, as Arm's other
// callers do and as config.MustEnv does for a missing variable.
func MustStandardAutoTopUp(pool *pgxpool.Pool, stripeKey string) *autotopup.Executor {
	exec, err := StandardAutoTopUp(pool, stripeKey, os.Getenv, nowUTC)
	if err != nil {
		refuseToStart(AutoTopUpEnv, err)
	}
	if exec.IntentProposerArmed() {
		slog.Warn("INTENT CUTOVER LEG ARMED — auto top-up seals intents instead of charging; a wallet refills only when cmd/intent-executor collects them",
			"env", AutoTopUpEnv, "cutover_env", Env)
	}
	return exec
}

// MustStandardCreditPurchase is StandardCreditPurchase for a binary's startup.
func MustStandardCreditPurchase(pool *pgxpool.Pool, stripeKey string) *creditpurchase.Executor {
	exec, err := StandardCreditPurchase(pool, stripeKey, os.Getenv, nowUTC)
	if err != nil {
		refuseToStart(CreditPurchaseEnv, err)
	}
	if exec.IntentProposerArmed() {
		slog.Warn("INTENT CUTOVER LEG ARMED — credit purchases seal intents and return no client_secret; the browser must poll",
			"env", CreditPurchaseEnv, "cutover_env", Env)
	}
	return exec
}

func refuseToStart(env string, err error) {
	slog.Error("intent cutover leg is misconfigured; refusing to start", "env", env, "error", err.Error())
	os.Exit(1)
}

func nowUTC() time.Time { return time.Now().UTC() }

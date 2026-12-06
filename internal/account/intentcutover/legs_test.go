package intentcutover

import (
	"context"
	"encoding/hex"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mirrorstack-ai/billing-engine/internal/intent/proposer"
	"github.com/mirrorstack-ai/billing-engine/internal/shared/signing"
)

func legsNow() time.Time { return time.Unix(0, 0).UTC() }

// lazyPool is a pool that never dials: pgxpool connects on first use and these
// tests only construct executors, so no database is reached.
func lazyPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), "postgres://unused:unused@127.0.0.1:1/unused")
	if err != nil {
		t.Fatalf("lazy pool: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func testSeedHex() string {
	seed := make([]byte, 32)
	for i := range seed {
		seed[i] = byte(i + 1)
	}
	return hex.EncodeToString(seed)
}

// recordingEnv answers from vars and remembers every key it was asked for, so
// a test can prove an unset leg never even looks at the cutover or the key.
type recordingEnv struct {
	vars map[string]string
	read map[string]bool
}

func newRecordingEnv(vars map[string]string) *recordingEnv {
	return &recordingEnv{vars: vars, read: map[string]bool{}}
}

func (e *recordingEnv) get(k string) string {
	e.read[k] = true
	return e.vars[k]
}

func TestLegIsItsOwnFlagOnTopOfTheCutover(t *testing.T) {
	cutover := &proposer.Proposer{}
	for _, legEnv := range []string{CreditPurchaseEnv, AutoTopUpEnv} {
		env := func(v string) func(string) string {
			return func(k string) string {
				if k == legEnv {
					return v
				}
				return ""
			}
		}
		if p, err := Leg(env(""), legEnv, cutover); p != nil || err != nil {
			t.Fatalf("%s unset must stay unarmed even with an armed cutover: %v %v", legEnv, p, err)
		}
		if p, err := Leg(env(Armed), legEnv, cutover); p != cutover || err != nil {
			t.Fatalf("%s armed must install the cutover's proposer: %v %v", legEnv, p, err)
		}
		var ae *ArmError
		if p, err := Leg(env(Armed), legEnv, nil); p != nil || !errors.As(err, &ae) || ae.Needs != Env || !errors.Is(err, ErrLegWithoutCutover) {
			t.Fatalf("%s armed without the cutover must refuse and name %s: %v %v", legEnv, Env, p, err)
		}
		if p, err := Leg(env("true"), legEnv, cutover); p != nil || !errors.As(err, &ae) || ae.Stage != "flag" || ae.Needs != legEnv || !errors.Is(err, ErrUnrecognisedFlag) {
			t.Fatalf("%s=true must refuse by name, never arm: %v %v", legEnv, p, err)
		}
	}
}

// 🔴 The production environment today (mirrorstack-infra stacks/billing.go)
// sets the cutover and the evidence key on account-api and billing-cycle. That
// must arm NEITHER wallet leg: arming them is the owner's call.
func TestProductionCutoverEnvironmentArmsNoWalletLeg(t *testing.T) {
	prod := map[string]string{Env: Armed, signing.EnvBillingEvidenceKey: testSeedHex()}

	env := newRecordingEnv(prod)
	topUp, err := StandardAutoTopUp(lazyPool(t), "sk_test_unused", env.get, legsNow)
	if err != nil || topUp.IntentProposerArmed() {
		t.Fatalf("auto top-up armed by the cutover alone: armed=%v err=%v", topUp != nil && topUp.IntentProposerArmed(), err)
	}
	purchase, err := StandardCreditPurchase(lazyPool(t), "sk_test_unused", env.get, legsNow)
	if err != nil || purchase.IntentProposerArmed() {
		t.Fatalf("credit purchase armed by the cutover alone: armed=%v err=%v", purchase != nil && purchase.IntentProposerArmed(), err)
	}
	if env.read[Env] || env.read[signing.EnvBillingEvidenceKey] {
		t.Fatalf("an unset leg read the cutover or the key: %v", env.read)
	}
}

// The arming path itself, exercised end to end rather than reasoned about:
// both flags plus key material install a real proposer on each leg.
func TestBothFlagsArmEachWalletLeg(t *testing.T) {
	topUp, err := StandardAutoTopUp(lazyPool(t), "sk_test_unused", newRecordingEnv(map[string]string{
		Env: Armed, AutoTopUpEnv: Armed, signing.EnvBillingEvidenceKey: testSeedHex(),
	}).get, legsNow)
	if err != nil || !topUp.IntentProposerArmed() {
		t.Fatalf("auto top-up with both flags: armed=%v err=%v", topUp != nil && topUp.IntentProposerArmed(), err)
	}
	purchase, err := StandardCreditPurchase(lazyPool(t), "sk_test_unused", newRecordingEnv(map[string]string{
		Env: Armed, CreditPurchaseEnv: Armed, signing.EnvBillingEvidenceKey: testSeedHex(),
	}).get, legsNow)
	if err != nil || !purchase.IntentProposerArmed() {
		t.Fatalf("credit purchase with both flags: armed=%v err=%v", purchase != nil && purchase.IntentProposerArmed(), err)
	}
}

// Each leg's flag arms only that leg.
func TestOneLegFlagDoesNotArmTheOther(t *testing.T) {
	vars := map[string]string{Env: Armed, AutoTopUpEnv: Armed, signing.EnvBillingEvidenceKey: testSeedHex()}
	purchase, err := StandardCreditPurchase(lazyPool(t), "sk_test_unused", newRecordingEnv(vars).get, legsNow)
	if err != nil || purchase.IntentProposerArmed() {
		t.Fatalf("the auto top-up flag armed credit purchase: armed=%v err=%v", purchase != nil && purchase.IntentProposerArmed(), err)
	}
}

func TestAMisconfiguredLegRefusesToBuild(t *testing.T) {
	var ae *ArmError
	// Leg flag without the cutover.
	if _, err := StandardAutoTopUp(lazyPool(t), "sk_test_unused", newRecordingEnv(map[string]string{AutoTopUpEnv: Armed}).get, legsNow); !errors.Is(err, ErrLegWithoutCutover) {
		t.Fatalf("leg without cutover: %v", err)
	}
	// Both flags, no key material: the cutover's own refusal, naming the key.
	if _, err := StandardCreditPurchase(lazyPool(t), "sk_test_unused", newRecordingEnv(map[string]string{Env: Armed, CreditPurchaseEnv: Armed}).get, legsNow); !errors.As(err, &ae) || ae.Needs != signing.EnvBillingEvidenceKey {
		t.Fatalf("both flags without the key must name it: %v", err)
	}
	// A truthy-looking leg value is not the armed literal.
	if _, err := StandardAutoTopUp(lazyPool(t), "sk_test_unused", newRecordingEnv(map[string]string{AutoTopUpEnv: "1"}).get, legsNow); !errors.Is(err, ErrUnrecognisedFlag) {
		t.Fatalf("leg=1: %v", err)
	}
}

package architecture

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// 🔴 auto-top-up must have ONE installation site, not six.
//
// Until 2026-08-30 the same five lines — NewExecutor(NewStore(pool),
// creditledger.NewStore(pool), NewAutoTopUpClient(stripeKey)) — were repeated
// in six binaries: account-api, account-webhook,
// account-webhook-eventbridge, billing-cycle, infra-egress-sync and
// infra-ssr-compute-sync.
//
// That matters for the intent migration specifically. cycle.Service has one
// constructor, so its cutover had one hang point. Auto-top-up had six chances
// to miss one — and SECURITY.md records that four ordinary read and ingest
// paths reach this executor, so a missed site is not a cosmetic inconsistency,
// it is a path that still collects after the leg is believed cut over.
//
// The hang point is now intentcutover.MustStandardAutoTopUp (and
// MustStandardCreditPurchase for the purchase leg): that is where a leg's own
// flag arms it. A binary that calls the bare constructor instead builds an
// executor no configuration can arm — the BILL-2 defect, core-v2#2086 — so
// the bare constructors are banned in cmd/ too, not only the old NewExecutor.
//
// This test fails if a seventh site appears, or if one drifts back to
// building its own.
func TestAutoTopUpIsInstalledThroughOneConstructor(t *testing.T) {
	banned := map[string]map[string]bool{
		"autotopup":      {"NewExecutor": true, "NewStandardExecutor": true},
		"creditpurchase": {"NewExecutor": true},
	}
	// The one bare purchase executor allowed in cmd/: the Stripe event
	// consumer only reconciles webhooks for purchases already at the provider
	// (creditrecovery.GuardWebhookReconciler). It never starts a purchase, so
	// there is nothing to arm. An entry not seen below fails the test, so the
	// exception cannot outlive the call it excuses.
	allowed := map[string]bool{
		"cmd/account-webhook-eventbridge/main.go creditpurchase.NewExecutor": false,
	}

	var offenders []string
	err := filepath.Walk("../../cmd", func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		rel := strings.TrimPrefix(filepath.ToSlash(path), "../../")
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			pkg, ok := sel.X.(*ast.Ident)
			if !ok || !banned[pkg.Name][sel.Sel.Name] {
				return true
			}
			key := rel + " " + pkg.Name + "." + sel.Sel.Name
			if _, ok := allowed[key]; ok {
				allowed[key] = true
				return true
			}
			offenders = append(offenders, fset.Position(call.Pos()).String()+" "+pkg.Name+"."+sel.Sel.Name)
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatalf("walk cmd/: %v", err)
	}

	if len(offenders) > 0 {
		t.Fatalf("a binary builds its own wallet-funding executor instead of using "+
			"intentcutover.MustStandardAutoTopUp / MustStandardCreditPurchase:\n  %s\n\n"+
			"Every installation site is a place the intent cutover has to find. Four "+
			"ordinary read and ingest paths reach the auto top-up executor, so a missed "+
			"site is a path no flag can arm.", strings.Join(offenders, "\n  "))
	}

	var stale []string
	for key, seen := range allowed {
		if !seen {
			stale = append(stale, key)
		}
	}
	sort.Strings(stale)
	if len(stale) > 0 {
		t.Fatalf("an allowed bare constructor call is gone; delete its entry:\n  %s",
			strings.Join(stale, "\n  "))
	}
}

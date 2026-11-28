// Package platformfunded answers one question: is this org one of the
// platform's own orgs (PORG), whose funding the platform carries itself? And,
// for the service-status gate only, the same question for a USER (PUSR, #387):
// the platform's own test accounts, whose account-level agent turns would
// otherwise be blocked on the card gate.
//
// The answer is DERIVED, never stored: no column, table, setter route, RPC or
// operator identity exists for it. Membership is a pure function of one config
// list (PLATFORM_ORG_IDS, or PLATFORM_USER_IDS for users; set by
// infrastructure as code) read once at process start, so nothing a request
// carries can add an org or a user to a set.
//
// It is tested FIRST in each gate (service status, register app, quote
// change): an org in PORG is eligible whatever account rows exist for it — a
// card-less, unfunded or delinquent account never blocks or refuses it (#385).
// An org outside PORG follows the ordinary rules, unchanged. It never opens
// an account, card, invoice or charge — a
// platform-funded org's apps register as UNBILLED roster rows (account_id NULL,
// migration 041), which every charge leg skips. Every use is logged under
// AuditEvent with the gate that relied on it and the org id.
package platformfunded

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"github.com/google/uuid"
)

// EnvOrgIDs is the config key holding PORG: comma-separated org uuids.
// Unset or empty means no org is platform-funded (the production default).
const EnvOrgIDs = "PLATFORM_ORG_IDS"

// MaxOrgs bounds the list: PORG is the platform's own orgs, so a longer list
// is a misconfiguration, not a feature.
const MaxOrgs = 16

// EnvUserIDs is the config key holding PUSR: comma-separated user uuids.
// Unset or empty means no user is platform-funded (the production default).
const EnvUserIDs = "PLATFORM_USER_IDS"

// MaxUsers bounds the user list: PUSR is the platform's own test accounts.
const MaxUsers = 8

// AuditEvent is the stable log event name of one use of the attribute.
const AuditEvent = "platform_funded.used"

// The gates that consult the set; each is the "gate" field of its audit line.
const (
	GateRegisterApp  = "register_app"
	GateQuoteChange  = "quote_change"
	GateServiceState = "service_status"
)

// Set is the platform-org set. The zero value is empty and a Set is immutable
// after Parse: no method adds to it.
type Set struct {
	orgs map[uuid.UUID]struct{}
}

// Parse reads a comma-separated list of org uuids. It fails closed and is
// all-or-nothing: any malformed, nil-uuid or surplus entry returns the EMPTY
// set and an error, so a config typo can never widen the set.
func Parse(raw string) (Set, error) {
	orgs, err := parseIDs(raw, EnvOrgIDs, MaxOrgs)
	return Set{orgs: orgs}, err
}

// parseIDs is the one all-or-nothing list parser behind Parse and ParseUsers.
// Any malformed, nil-uuid or surplus entry returns a nil map and an error.
func parseIDs(raw, key string, max int) (map[uuid.UUID]struct{}, error) {
	ids := make(map[uuid.UUID]struct{})
	for i, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		id, err := uuid.Parse(part)
		if err != nil || id == uuid.Nil {
			return nil, fmt.Errorf("%s: entry %d is not a non-nil uuid", key, i)
		}
		ids[id] = struct{}{}
		if len(ids) > max {
			return nil, fmt.Errorf("%s: more than %d entries", key, max)
		}
	}
	return ids, nil
}

// FromProcessEnv reads PORG from the process environment, for a binary's main.
// A rejected list is logged at ERROR and yields the empty set — fail closed,
// never a crash that would take a billing Lambda down over a config typo.
func FromProcessEnv() Set {
	set, err := Parse(os.Getenv(EnvOrgIDs))
	if err != nil {
		slog.Error("platform org list rejected: no org is platform-funded", "error", err)
		return Set{}
	}
	if len(set.orgs) > 0 {
		slog.Info("platform org set loaded", "orgs", len(set.orgs))
	}
	return set
}

// Funded reports whether orgID is in PORG. The nil uuid never is.
func (s Set) Funded(orgID uuid.UUID) bool {
	_, ok := s.orgs[orgID]
	return ok && orgID != uuid.Nil
}

// Len is the number of orgs in the set.
func (s Set) Len() int { return len(s.orgs) }

// Audit records one use of the attribute. Call it only on the path that
// actually relies on the attribute, never on a lookup that came back false.
func Audit(ctx context.Context, gate string, orgID uuid.UUID) {
	slog.InfoContext(ctx, "platform_funded used: platform carries this org's funding, nothing is charged",
		"event", AuditEvent, "gate", gate, "org_id", orgID.String())
}

// UserSet is the platform-user set (PUSR, #387). It is consulted by the
// service-status gate ONLY: no register-app, quote or charge path reads it.
// The zero value is empty and a UserSet is immutable after ParseUsers: no
// method adds to it.
type UserSet struct {
	users map[uuid.UUID]struct{}
}

// ParseUsers reads a comma-separated list of user uuids, all-or-nothing
// exactly like Parse: any malformed, nil-uuid or surplus (> MaxUsers) entry
// returns the EMPTY set and an error.
func ParseUsers(raw string) (UserSet, error) {
	users, err := parseIDs(raw, EnvUserIDs, MaxUsers)
	return UserSet{users: users}, err
}

// UsersFromProcessEnv reads PUSR from the process environment, for a binary's
// main. A rejected list is logged at ERROR and yields the empty set.
func UsersFromProcessEnv() UserSet {
	set, err := ParseUsers(os.Getenv(EnvUserIDs))
	if err != nil {
		slog.Error("platform user list rejected: no user is platform-funded", "error", err)
		return UserSet{}
	}
	if len(set.users) > 0 {
		slog.Info("platform user set loaded", "users", len(set.users))
	}
	return set
}

// Funded reports whether userID is in PUSR. The nil uuid never is.
func (s UserSet) Funded(userID uuid.UUID) bool {
	_, ok := s.users[userID]
	return ok && userID != uuid.Nil
}

// Len is the number of users in the set.
func (s UserSet) Len() int { return len(s.users) }

// AuditUser records one use of the attribute for a user: the user id only,
// never an email or a name. Call it only on the path that relies on it.
func AuditUser(ctx context.Context, gate string, userID uuid.UUID) {
	slog.InfoContext(ctx, "platform_funded used: platform carries this user's funding, nothing is charged",
		"event", AuditEvent, "gate", gate, "user_id", userID.String())
}

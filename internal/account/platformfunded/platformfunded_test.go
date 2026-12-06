package platformfunded_test

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"log/slog"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/mirrorstack-ai/billing-engine/internal/account/platformfunded"
	"github.com/mirrorstack-ai/billing-engine/internal/account/platformfunded/pftest"
)

func TestParse_MembershipIsExactlyTheConfiguredList(t *testing.T) {
	a, b, outsider := uuid.New(), uuid.New(), uuid.New()
	set, err := platformfunded.Parse(" " + a.String() + " ,\t" + b.String() + ",," + a.String())
	require.NoError(t, err)
	require.Equal(t, 2, set.Len(), "blank and duplicate entries collapse")
	require.True(t, set.Funded(a))
	require.True(t, set.Funded(b))
	require.False(t, set.Funded(outsider), "an org outside PORG never gets the attribute")
	require.False(t, set.Funded(uuid.Nil))
}

func TestEmptyConfigAndZeroSetFundNobody(t *testing.T) {
	var zero platformfunded.Set
	require.False(t, zero.Funded(uuid.New()))
	for _, raw := range []string{"", " , "} {
		set, err := platformfunded.Parse(raw)
		require.NoError(t, err, raw)
		require.Zero(t, set.Len(), raw)
	}
}

func TestParse_AnyBadEntryFailsClosedToTheEmptySet(t *testing.T) {
	good := uuid.New()
	var tooMany []string
	for i := 0; i <= platformfunded.MaxOrgs; i++ {
		tooMany = append(tooMany, uuid.NewString())
	}
	for name, raw := range map[string]string{
		"malformed":    good.String() + ",not-a-uuid",
		"nil uuid":     good.String() + "," + uuid.Nil.String(),
		"over the cap": strings.Join(tooMany, ","),
	} {
		set, err := platformfunded.Parse(raw)
		require.Error(t, err, name)
		require.Zero(t, set.Len(), "%s: the good entry must NOT survive a bad one", name)
		require.False(t, set.Funded(good), name)
	}
}

func TestFromProcessEnv_ReadsPlatformOrgIDsAndRejectsGarbageWithoutCrashing(t *testing.T) {
	org := uuid.New()
	t.Setenv(platformfunded.EnvOrgIDs, org.String())
	require.True(t, platformfunded.FromProcessEnv().Funded(org))
	t.Setenv(platformfunded.EnvOrgIDs, "garbage")
	require.Zero(t, platformfunded.FromProcessEnv().Len())
}

func TestAudit_WritesTheStableEventWithGateAndOrg(t *testing.T) {
	uses := pftest.Capture(t)
	org := uuid.New()
	platformfunded.Audit(context.Background(), platformfunded.GateRegisterApp, org)
	require.Equal(t, []pftest.Use{{Gate: "register_app", OrgID: org.String()}}, uses())
}

// "No setter route, no operator, no database write" as a property of the
// package: its exported surface is the read side plus the audit line, and it
// imports nothing that reaches a database or the network.
func TestPackageHasNoSetterAndNoDatabase(t *testing.T) {
	pkgs, err := parser.ParseDir(token.NewFileSet(), ".", func(fi os.FileInfo) bool {
		return !strings.HasSuffix(fi.Name(), "_test.go")
	}, 0)
	require.NoError(t, err)
	var exported []string
	for _, pkg := range pkgs {
		for name, file := range pkg.Files {
			for _, imp := range file.Imports {
				for _, banned := range []string{"database/sql", "net/http", "jackc/pgx", "account/db", "shared/stripe"} {
					require.NotContains(t, imp.Path.Value, banned, name)
				}
			}
			for _, decl := range file.Decls {
				if d, ok := decl.(*ast.FuncDecl); ok && d.Name.IsExported() {
					if d.Recv != nil {
						recv := d.Recv.List[0].Type.(*ast.Ident).Name
						exported = append(exported, recv+"."+d.Name.Name)
					} else {
						exported = append(exported, d.Name.Name)
					}
				}
			}
		}
	}
	sort.Strings(exported)
	require.Equal(t, []string{"Audit", "AuditUser", "FromProcessEnv", "Parse", "ParseUsers", "Set.Funded", "Set.Len",
		"UserSet.Funded", "UserSet.Len", "UsersFromProcessEnv"}, exported)
}

// --- PUSR (#387): the user set, parsed exactly like the org set ---

func TestParseUsers_MembershipIsExactlyTheConfiguredList(t *testing.T) {
	a, b, outsider := uuid.New(), uuid.New(), uuid.New()
	set, err := platformfunded.ParseUsers(" " + a.String() + " ,\t" + b.String() + ",," + a.String())
	require.NoError(t, err)
	require.Equal(t, 2, set.Len(), "blank and duplicate entries collapse")
	require.True(t, set.Funded(a))
	require.True(t, set.Funded(b))
	require.False(t, set.Funded(outsider), "a user outside PUSR never gets the attribute")
	require.False(t, set.Funded(uuid.Nil))

	var zero platformfunded.UserSet
	require.False(t, zero.Funded(a))
	empty, err := platformfunded.ParseUsers(" , ")
	require.NoError(t, err)
	require.Zero(t, empty.Len())
}

func TestParseUsers_AnyBadEntryFailsClosedToTheEmptySet(t *testing.T) {
	good := uuid.New()
	var atCap, overCap []string
	for i := 0; i < platformfunded.MaxUsers; i++ {
		atCap = append(atCap, uuid.NewString())
	}
	overCap = append(append(overCap, atCap...), uuid.NewString())
	ok, err := platformfunded.ParseUsers(strings.Join(atCap, ","))
	require.NoError(t, err)
	require.Equal(t, 8, ok.Len(), "the cap is 8 users")

	for name, raw := range map[string]string{
		"malformed":    good.String() + ",not-a-uuid",
		"nil uuid":     good.String() + "," + uuid.Nil.String(),
		"over the cap": good.String() + "," + strings.Join(overCap[1:], ","),
	} {
		set, err := platformfunded.ParseUsers(raw)
		require.Error(t, err, name)
		require.Zero(t, set.Len(), "%s: the good entry must NOT survive a bad one", name)
		require.False(t, set.Funded(good), name)
	}
}

// levels records the level of every log line, so a test can see the ERROR.
type levels struct {
	mu  sync.Mutex
	got []slog.Level
}

func (h *levels) Enabled(context.Context, slog.Level) bool { return true }
func (h *levels) WithAttrs([]slog.Attr) slog.Handler       { return h }
func (h *levels) WithGroup(string) slog.Handler            { return h }
func (h *levels) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.got = append(h.got, r.Level)
	return nil
}

func TestUsersFromProcessEnv_ReadsTheKeyAndLogsAnErrorOnGarbage(t *testing.T) {
	h := &levels{}
	prev := slog.Default()
	slog.SetDefault(slog.New(h))
	t.Cleanup(func() { slog.SetDefault(prev) })

	user := uuid.New()
	t.Setenv(platformfunded.EnvUserIDs, user.String())
	require.Equal(t, "PLATFORM_USER_IDS", platformfunded.EnvUserIDs)
	require.True(t, platformfunded.UsersFromProcessEnv().Funded(user))
	require.NotContains(t, h.got, slog.LevelError)
	require.False(t, platformfunded.FromProcessEnv().Funded(user), "the user key never feeds the org set")

	t.Setenv(platformfunded.EnvUserIDs, user.String()+",garbage")
	set := platformfunded.UsersFromProcessEnv()
	require.Zero(t, set.Len())
	require.False(t, set.Funded(user))
	require.Contains(t, h.got, slog.LevelError)
}

func TestAuditUser_WritesTheStableEventWithGateAndUserOnly(t *testing.T) {
	uses := pftest.Capture(t)
	user := uuid.New()
	platformfunded.AuditUser(context.Background(), platformfunded.GateServiceState, user)
	require.Equal(t, []pftest.Use{{Gate: "service_status", UserID: user.String()}}, uses())
}

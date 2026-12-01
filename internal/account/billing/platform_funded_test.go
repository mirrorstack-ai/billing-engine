package billing_test

// TB-FUND (billing-engine#348), the serving-standing leg: without it a
// platform-funded org's unbilled apps would be BLOCKED at the edge on the card
// gate. PORG is tested FIRST (#385), so a card-less account row cannot block it
// either. The audit line proves the path ran; the controls prove nothing else moved.

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/mirrorstack-ai/billing-engine/internal/account/billing"
	"github.com/mirrorstack-ai/billing-engine/internal/account/eligibility"
	"github.com/mirrorstack-ai/billing-engine/internal/account/platformfunded"
	"github.com/mirrorstack-ai/billing-engine/internal/account/platformfunded/pftest"
)

func porgStatusSvc(t *testing.T, store *fakeStore, orgs ...uuid.UUID) *billing.Service {
	t.Helper()
	ids := make([]string, len(orgs))
	for i, o := range orgs {
		ids[i] = o.String()
	}
	set, err := platformfunded.Parse(strings.Join(ids, ","))
	require.NoError(t, err)
	return billing.NewService(store, &fakeStripe{}, "").WithPlatformOrgs(set)
}

func TestGetServiceStatus_PlatformFundedOrgWithNoFundingIsNotBlockedAndIsAudited(t *testing.T) {
	uses := pftest.Capture(t)
	store := newFakeStore()
	org := uuid.New() // no designation, no account, no card

	resp, err := porgStatusSvc(t, store, org).GetServiceStatus(context.Background(),
		billing.GetServiceStatusRequest{OrgID: org})

	require.NoError(t, err)
	require.False(t, resp.Blocked)
	require.Equal(t, string(eligibility.ReasonEligible), resp.Reason)
	require.Equal(t, []pftest.Use{{Gate: platformfunded.GateServiceState, OrgID: org.String()}}, uses())
}

func TestGetServiceStatus_OrgOutsidePORGStaysBlockedOnTheCardGate(t *testing.T) {
	uses := pftest.Capture(t)
	store := newFakeStore()
	porg, outsider := uuid.New(), uuid.New()

	resp, err := porgStatusSvc(t, store, porg).GetServiceStatus(context.Background(),
		billing.GetServiceStatusRequest{OrgID: outsider})

	require.NoError(t, err)
	require.True(t, resp.Blocked)
	require.Equal(t, string(eligibility.ReasonNoUsableCard), resp.Reason)
	require.Empty(t, uses())
}

// cardLessOrgAccount seeds the #385 production shape: an org whose funding
// RESOLVES to an account that has no usable card and owes two invoices.
func cardLessOrgAccount(store *fakeStore) (org uuid.UUID) {
	org, acct := uuid.New(), uuid.New()
	store.accountsByOrg[org] = fakeAccount{id: acct}
	store.fundedOrgs[org] = true
	store.serviceSignals[acct] = billing.ServiceSignals{UsableCardCount: 0}
	store.unpaidCount[acct] = 2
	return org
}

func TestGetServiceStatus_PlatformFundedWinsOverACardLessResolvedAccount(t *testing.T) {
	// billing-engine#385: PORG is tested FIRST, so a card-less (and delinquent)
	// account that resolves for the org never blocks it.
	uses := pftest.Capture(t)
	store := newFakeStore()
	org := cardLessOrgAccount(store)

	resp, err := porgStatusSvc(t, store, org).GetServiceStatus(context.Background(),
		billing.GetServiceStatusRequest{OrgID: org})

	require.NoError(t, err)
	require.False(t, resp.Blocked)
	require.Equal(t, string(eligibility.ReasonEligible), resp.Reason)
	require.Equal(t, []pftest.Use{{Gate: platformfunded.GateServiceState, OrgID: org.String()}}, uses())
}

func TestGetServiceStatus_CardLessResolvedAccountOutsidePORGStaysBlocked(t *testing.T) {
	// Negative control for the test above: the SAME facts for an org NOT in
	// PORG, under another org's set and under the zero set (production default).
	for name, set := range map[string][]uuid.UUID{"another org in PORG": {uuid.New()}, "zero set": nil} {
		t.Run(name, func(t *testing.T) {
			uses := pftest.Capture(t)
			store := newFakeStore()
			org := cardLessOrgAccount(store)

			resp, err := porgStatusSvc(t, store, set...).GetServiceStatus(context.Background(),
				billing.GetServiceStatusRequest{OrgID: org})

			require.NoError(t, err)
			require.True(t, resp.Blocked)
			require.Equal(t, string(eligibility.ReasonNoUsableCard), resp.Reason)
			require.Empty(t, uses())
		})
	}
}

func TestGetServiceStatus_PlatformFundedNeverAppliesToAUser(t *testing.T) {
	uses := pftest.Capture(t)
	store := newFakeStore()
	user := uuid.New()

	resp, err := porgStatusSvc(t, store, user).GetServiceStatus(context.Background(),
		billing.GetServiceStatusRequest{UserID: user})

	require.NoError(t, err)
	require.True(t, resp.Blocked)
	require.Equal(t, string(eligibility.ReasonNoUsableCard), resp.Reason)
	require.Empty(t, uses())
}

// --- PUSR (billing-engine#387): a listed user is never blocked on the card gate ---

func pusrStatusSvc(t *testing.T, store *fakeStore, users ...uuid.UUID) *billing.Service {
	t.Helper()
	ids := make([]string, len(users))
	for i, u := range users {
		ids[i] = u.String()
	}
	set, err := platformfunded.ParseUsers(strings.Join(ids, ","))
	require.NoError(t, err)
	return billing.NewService(store, &fakeStripe{}, "").WithPlatformUsers(set)
}

// cardLessUserAccount seeds a user whose billing account has no usable card
// and owes two invoices.
func cardLessUserAccount(store *fakeStore) (user uuid.UUID) {
	user, acct := uuid.New(), uuid.New()
	store.accountsByUser[user] = fakeAccount{id: acct}
	store.serviceSignals[acct] = billing.ServiceSignals{UsableCardCount: 0}
	store.unpaidCount[acct] = 2
	return user
}

func TestGetServiceStatus_PlatformFundedUserIsNeverBlockedAndIsAudited(t *testing.T) {
	for name, seed := range map[string]func(*fakeStore) uuid.UUID{
		"no account":        func(*fakeStore) uuid.UUID { return uuid.New() },
		"card-less account": cardLessUserAccount,
	} {
		t.Run(name, func(t *testing.T) {
			uses := pftest.Capture(t)
			store := newFakeStore()
			user := seed(store)

			resp, err := pusrStatusSvc(t, store, user).GetServiceStatus(context.Background(),
				billing.GetServiceStatusRequest{UserID: user})

			require.NoError(t, err)
			require.False(t, resp.Blocked)
			require.Equal(t, string(eligibility.ReasonEligible), resp.Reason)
			require.Equal(t, []pftest.Use{{Gate: platformfunded.GateServiceState, UserID: user.String()}}, uses())
		})
	}
}

func TestGetServiceStatus_UserOutsidePUSRStaysBlocked(t *testing.T) {
	// Negative control: the SAME facts for a user NOT in PUSR, under another
	// user's set and under the zero set (production default).
	listed := uuid.New()
	for name, seed := range map[string]func(*fakeStore) uuid.UUID{
		"no account":        func(*fakeStore) uuid.UUID { return uuid.New() },
		"card-less account": cardLessUserAccount,
	} {
		for setName, svc := range map[string]func(*fakeStore) *billing.Service{
			"other user listed": func(s *fakeStore) *billing.Service { return pusrStatusSvc(t, s, listed) },
			"zero set":          func(s *fakeStore) *billing.Service { return billing.NewService(s, &fakeStripe{}, "") },
		} {
			t.Run(name+"/"+setName, func(t *testing.T) {
				uses := pftest.Capture(t)
				store := newFakeStore()
				user := seed(store)

				resp, err := svc(store).GetServiceStatus(context.Background(),
					billing.GetServiceStatusRequest{UserID: user})

				require.NoError(t, err)
				require.True(t, resp.Blocked)
				require.Equal(t, string(eligibility.ReasonNoUsableCard), resp.Reason)
				require.Empty(t, uses())
			})
		}
	}
}

func TestGetServiceStatus_PUSRNeverAppliesToAnOrg(t *testing.T) {
	// A uuid listed as a USER grants nothing when it arrives as an org id, and
	// an org request is decided exactly as before.
	uses := pftest.Capture(t)
	store := newFakeStore()
	id := uuid.New()

	resp, err := pusrStatusSvc(t, store, id).GetServiceStatus(context.Background(),
		billing.GetServiceStatusRequest{OrgID: id})

	require.NoError(t, err)
	require.True(t, resp.Blocked)
	require.Equal(t, string(eligibility.ReasonNoUsableCard), resp.Reason)
	require.Empty(t, uses())
}

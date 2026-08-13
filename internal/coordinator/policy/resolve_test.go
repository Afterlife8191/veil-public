package policy

import (
	"errors"
	"strings"
	"testing"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

var (
	plannerID  = model.NewID()
	builderID  = model.NewID()
	reviewerID = model.NewID()
	retiredID  = model.NewID()
)

func testBindings() []Binding {
	return []Binding{
		{ID: plannerID, Role: "planner", Enabled: true},
		{ID: builderID, Role: "builder", Enabled: true},
		{ID: reviewerID, Role: "reviewer", Enabled: true},
		{ID: retiredID, Role: "archivist", Enabled: false},
	}
}

func allow(from, to model.Name) model.HandoffRule {
	return model.HandoffRule{ID: model.NewID(), ChannelID: model.NewID(), FromRole: from, ToRole: to}
}

func ownerContext() Context {
	return Context{
		ChannelName:  "project-a",
		DispatchMode: model.DispatchAuto,
		Author:       Author{Type: model.AuthorHuman},
		Bindings:     testBindings(),
	}
}

func agentContext(role model.Name, id model.ID) Context {
	c := ownerContext()
	c.Author = Author{Type: model.AuthorAgent, Role: role, BindingID: id}
	return c
}

func resolveOneMention(t *testing.T, ctx Context, req Request) Resolution {
	t.Helper()
	out, err := ResolveMentions(ctx, []Request{req})
	if err != nil {
		t.Fatalf("ResolveMentions: %v", err)
	}
	if len(out) != 1 {
		t.Fatalf("got %d resolutions, want 1", len(out))
	}
	return out[0]
}

// TestUnroutableMentionsCreateNoJobAndSayWhy is acceptance scenario 11.
//
// Each outcome is asserted with its own reason, because an operator shown only
// "no job was created" cannot tell a typo from a policy refusal, and the two
// need opposite responses.
func TestUnroutableMentionsCreateNoJobAndSayWhy(t *testing.T) {
	cases := []struct {
		name   string
		ctx    Context
		req    Request
		want   model.MentionResolution
		detail string
	}{
		{"unknown role", ownerContext(), Request{Role: "nobody"},
			model.ResolutionUnknownRole, "no binding"},
		{"disabled binding", ownerContext(), Request{Role: "archivist"},
			model.ResolutionDisabledBinding, "disabled"},
		{"cross channel", ownerContext(), Request{Channel: "project-b", Role: "builder"},
			model.ResolutionCrossChannel, "does not route between channels"},
		{"self mention", agentContext("builder", builderID), Request{Role: "builder"},
			model.ResolutionSelfMention, "may not mention itself"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := resolveOneMention(t, tc.ctx, tc.req)
			if got.Resolution != tc.want {
				t.Fatalf("resolution = %q, want %q", got.Resolution, tc.want)
			}
			if got.Resolution.CreatesJob() {
				t.Error("an unroutable mention created a job")
			}
			if got.JobState != "" || got.BindingID != "" {
				t.Errorf("job state %q / binding %q set on an unroutable mention",
					got.JobState, got.BindingID)
			}
			if !strings.Contains(got.Detail, tc.detail) {
				t.Errorf("detail = %q, want it to mention %q", got.Detail, tc.detail)
			}
		})
	}
}

// TestCrossChannelBeatsEveryOtherReason covers the ordering of the checks. A
// cross-channel mention of a role that is also unknown locally must report the
// cross-channel refusal: telling the operator "unknown role" would suggest that
// creating that binding here would help, which is the opposite of the design.
func TestCrossChannelBeatsEveryOtherReason(t *testing.T) {
	got := resolveOneMention(t, ownerContext(), Request{Channel: "project-b", Role: "nobody"})
	if got.Resolution != model.ResolutionCrossChannel {
		t.Fatalf("resolution = %q, want cross_channel", got.Resolution)
	}
}

// TestDefaultDenyHandoff is the design: a channel with no handoff rules denies every
// agent-to-agent mention while still allowing owner mentions.
func TestDefaultDenyHandoff(t *testing.T) {
	agent := agentContext("builder", builderID)
	got := resolveOneMention(t, agent, Request{Role: "reviewer"})
	if got.Resolution != model.ResolutionQuarantinedPolicy {
		t.Fatalf("resolution = %q, want quarantined_policy", got.Resolution)
	}
	if got.JobState != model.JobQuarantined || got.QuarantineCause != model.QuarantinePolicy {
		t.Fatalf("job = %s(%s), want quarantined(policy)", got.JobState, got.QuarantineCause)
	}
	if !strings.Contains(got.Detail, "builder -> reviewer") {
		t.Errorf("detail = %q, want it to name the forbidden edge", got.Detail)
	}

	// The owner is not bound by the ACL.
	owner := resolveOneMention(t, ownerContext(), Request{Role: "reviewer"})
	if owner.Resolution != model.ResolutionResolved || owner.JobState != model.JobQueued {
		t.Fatalf("owner mention = %s/%s, want resolved/queued", owner.Resolution, owner.JobState)
	}

	// With the edge allowed, the same agent mention routes.
	agent.HandoffRules = []model.HandoffRule{allow("builder", "reviewer")}
	allowed := resolveOneMention(t, agent, Request{Role: "reviewer"})
	if allowed.Resolution != model.ResolutionResolved || allowed.JobState != model.JobQueued {
		t.Fatalf("allowed handoff = %s/%s, want resolved/queued", allowed.Resolution, allowed.JobState)
	}
}

// TestHandoffEdgesAreDirected guards against an ACL that reads as symmetric. An
// builder allowed to hand to the reviewer does not thereby let the
// reviewer hand back.
func TestHandoffEdgesAreDirected(t *testing.T) {
	rules := []model.HandoffRule{allow("builder", "reviewer")}
	if !HandoffAllowed(rules, "builder", "reviewer") {
		t.Error("the declared edge is not allowed")
	}
	if HandoffAllowed(rules, "reviewer", "builder") {
		t.Error("an edge was allowed in reverse")
	}
	if HandoffAllowed(nil, "builder", "reviewer") {
		t.Error("an empty rule set allowed a handoff")
	}
}

// TestAgentUrgencyIsClampedAndVisible is the design and acceptance scenario 5: only
// an owner may create urgent work, and an agent's request for it is retained
// rather than discarded.
func TestAgentUrgencyIsClampedAndVisible(t *testing.T) {
	agent := agentContext("planner", plannerID)
	agent.HandoffRules = []model.HandoffRule{allow("planner", "builder")}

	got := resolveOneMention(t, agent, Request{Role: "builder", Priority: model.PriorityUrgent})
	if got.EffectivePriority != model.PriorityNormal {
		t.Fatalf("effective priority = %q, want normal", got.EffectivePriority)
	}
	if got.RequestedPriority != model.PriorityUrgent {
		t.Fatalf("requested priority = %q, want the original urgent retained", got.RequestedPriority)
	}
	if !got.Downgraded() {
		t.Error("the downgrade is not visible")
	}
	if !strings.Contains(got.Detail, "priority_downgraded") {
		t.Errorf("detail = %q, want the priority_downgraded outcome", got.Detail)
	}

	// An owner's urgent survives.
	owner := resolveOneMention(t, ownerContext(), Request{Role: "builder", Priority: model.PriorityUrgent})
	if owner.EffectivePriority != model.PriorityUrgent || owner.Downgraded() {
		t.Fatalf("owner urgent = %q (downgraded=%v), want urgent and not downgraded",
			owner.EffectivePriority, owner.Downgraded())
	}
}

// TestClampSurvivesEveryOtherOutcome: a downgrade is recorded even when the
// mention goes nowhere. The record of what an agent asked for is worth keeping
// precisely when the request was refused.
func TestClampSurvivesEveryOtherOutcome(t *testing.T) {
	agent := agentContext("builder", builderID)
	for _, req := range []Request{
		{Role: "nobody", Priority: model.PriorityUrgent},
		{Role: "archivist", Priority: model.PriorityUrgent},
		{Role: "reviewer", Priority: model.PriorityUrgent}, // forbidden handoff
	} {
		got := resolveOneMention(t, agent, req)
		if got.EffectivePriority != model.PriorityNormal || !got.Downgraded() {
			t.Errorf("%s: priority %q/%q, want the clamp recorded",
				req.Role, got.RequestedPriority, got.EffectivePriority)
		}
	}
}

// TestDispatchModeDecidesOnlyAgentWork is the design.
func TestDispatchModeDecidesOnlyAgentWork(t *testing.T) {
	cases := []struct {
		mode   model.DispatchMode
		author model.AuthorType
		want   model.JobState
	}{
		{model.DispatchAuto, model.AuthorHuman, model.JobQueued},
		{model.DispatchManual, model.AuthorHuman, model.JobQueued},
		{model.DispatchAuto, model.AuthorAgent, model.JobQueued},
		{model.DispatchManual, model.AuthorAgent, model.JobAwaitingApproval},
		// A system author is coordinator work under owner authority.
		{model.DispatchManual, model.AuthorSystem, model.JobQueued},
	}
	for _, tc := range cases {
		if got := InitialJobState(tc.mode, tc.author); got != tc.want {
			t.Errorf("InitialJobState(%s, %s) = %s, want %s", tc.mode, tc.author, got, tc.want)
		}
	}
}

// TestManualModeHoldsAnAuthorizedHandoff is scenario 3's policy half: approval
// gating applies to a mention that is otherwise entirely legal.
func TestManualModeHoldsAnAuthorizedHandoff(t *testing.T) {
	agent := agentContext("builder", builderID)
	agent.DispatchMode = model.DispatchManual
	agent.HandoffRules = []model.HandoffRule{allow("builder", "reviewer")}

	got := resolveOneMention(t, agent, Request{Role: "reviewer"})
	if got.Resolution != model.ResolutionResolved {
		t.Fatalf("resolution = %q, want resolved", got.Resolution)
	}
	if got.JobState != model.JobAwaitingApproval {
		t.Fatalf("job state = %q, want awaiting_approval", got.JobState)
	}
}

// TestQuarantineHoldsEveryJobTheMessageCreates is the design's second stage: the
// text is stored, and the work it would start is held instead.
func TestQuarantineHoldsEveryJobTheMessageCreates(t *testing.T) {
	ctx := ownerContext()
	ctx.Quarantine = true
	ctx.QuarantineReason = "injection/ignore-previous at body:L2 (igno…ns)"

	out, err := ResolveMentions(ctx, []Request{{Role: "builder"}, {Role: "reviewer"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, got := range out {
		if got.Resolution != model.ResolutionQuarantinedPolicy {
			t.Errorf("%s: resolution = %q, want quarantined_policy", got.TargetRole, got.Resolution)
		}
		if got.JobState != model.JobQuarantined || got.QuarantineCause != model.QuarantinePolicy {
			t.Errorf("%s: job = %s(%s), want quarantined(policy)",
				got.TargetRole, got.JobState, got.QuarantineCause)
		}
		if !strings.Contains(got.Detail, "injection/ignore-previous") {
			t.Errorf("%s: detail = %q, want the finding's redacted reason", got.TargetRole, got.Detail)
		}
	}
}

// TestFanOutKeepsEveryTarget covers the design's fan-out: several roles on one
// message each get their own resolution, and the store charges one chain slot
// per resolution.
func TestFanOutKeepsEveryTarget(t *testing.T) {
	out, err := ResolveMentions(ownerContext(), []Request{
		{Role: "planner"}, {Role: "builder"}, {Role: "reviewer"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 3 {
		t.Fatalf("got %d resolutions, want 3", len(out))
	}
	seen := map[model.ID]bool{}
	for _, r := range out {
		if r.Resolution != model.ResolutionResolved {
			t.Errorf("%s: resolution = %q, want resolved", r.TargetRole, r.Resolution)
		}
		if seen[r.BindingID] {
			t.Errorf("%s: two resolutions target one binding", r.TargetRole)
		}
		seen[r.BindingID] = true
	}
}

// TestDuplicateTargetIsRejected is the design: a duplicate is refused rather than
// multiplied into duplicate work. It is the caller's mistake, so it is an error
// rather than a resolution.
func TestDuplicateTargetIsRejected(t *testing.T) {
	_, err := ResolveMentions(ownerContext(), []Request{{Role: "builder"}, {Role: "builder"}})
	if !errors.Is(err, ErrInvalidMention) {
		t.Fatalf("err = %v, want ErrInvalidMention", err)
	}
}

// TestAnEnabledBindingWinsOverDisabledHistory covers the lookup. the design allows at
// most one *enabled* binding per role, but disabled rows are kept for history,
// so a mention must not resolve to a retired binding that happens to come first.
func TestAnEnabledBindingWinsOverDisabledHistory(t *testing.T) {
	ctx := ownerContext()
	live := model.NewID()
	ctx.Bindings = []Binding{
		{ID: model.NewID(), Role: "builder", Enabled: false},
		{ID: live, Role: "builder", Enabled: true},
	}
	got := resolveOneMention(t, ctx, Request{Role: "builder"})
	if got.Resolution != model.ResolutionResolved || got.BindingID != live {
		t.Fatalf("resolved to %s (%s), want the enabled binding %s",
			got.BindingID, got.Resolution, live)
	}
}

// TestResolutionIsPure: the same inputs give the same outcomes, in order, with
// no dependence on the order mentions happen to arrive in.
func TestResolutionIsPure(t *testing.T) {
	ctx := agentContext("planner", plannerID)
	ctx.HandoffRules = []model.HandoffRule{allow("planner", "builder")}
	reqs := []Request{{Role: "builder"}, {Role: "reviewer"}, {Role: "nobody"}}

	first, err := ResolveMentions(ctx, reqs)
	if err != nil {
		t.Fatal(err)
	}
	second, err := ResolveMentions(ctx, reqs)
	if err != nil {
		t.Fatal(err)
	}
	for i := range first {
		if first[i] != second[i] {
			t.Fatalf("resolution %d differed between identical calls:\n%+v\n%+v",
				i, first[i], second[i])
		}
	}
	// And each mention is decided on its own: the forbidden reviewer handoff
	// does not affect the allowed builder one beside it.
	if first[0].Resolution != model.ResolutionResolved {
		t.Errorf("builder = %q, want resolved", first[0].Resolution)
	}
	if first[1].Resolution != model.ResolutionQuarantinedPolicy {
		t.Errorf("reviewer = %q, want quarantined_policy", first[1].Resolution)
	}
	if first[2].Resolution != model.ResolutionUnknownRole {
		t.Errorf("nobody = %q, want unknown_role", first[2].Resolution)
	}
}

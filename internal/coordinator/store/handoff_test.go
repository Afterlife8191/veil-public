package store

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// TestHandoffRulesAreDirectedAndAudited covers the design's storage half: an edge is
// one-way, and adding or removing one emits a visible system message in the
// same transaction.
func TestHandoffRulesAreDirectedAndAudited(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	before, err := f.s.ListHandoffRules(ctx, f.ch.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(before) != 0 {
		t.Fatalf("a new channel has %d handoff rules, want none: the default is deny", len(before))
	}

	res, _, err := f.s.AllowHandoff(ctx, f.ch.ID, "builder", "reviewer", "")
	if err != nil {
		t.Fatalf("AllowHandoff: %v", err)
	}
	if !res.Changed {
		t.Fatal("adding a new edge reported no change")
	}
	if res.Event.Kind != model.MessageSystemEvent || res.Event.AuthorType != model.AuthorSystem {
		t.Fatalf("event = %s/%s, want system_event/system", res.Event.Kind, res.Event.AuthorType)
	}
	if !strings.Contains(res.Event.Body, "builder -> reviewer") {
		t.Errorf("event body = %q, want it to name the edge", res.Event.Body)
	}
	// The event is a channel message, so it has a sequence and is visible in
	// history like anything else.
	if res.Event.Seq == 0 {
		t.Error("the audit event has no channel sequence")
	}

	rules, err := f.s.ListHandoffRules(ctx, f.ch.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(rules) != 1 || rules[0].FromRole != "builder" || rules[0].ToRole != "reviewer" {
		t.Fatalf("rules = %+v, want one builder -> reviewer edge", rules)
	}

	// Denying the reverse edge, which was never allowed, changes nothing and
	// says so — without appending an event for a change that did not happen.
	reverse, _, err := f.s.DenyHandoff(ctx, f.ch.ID, "reviewer", "builder", "")
	if err != nil {
		t.Fatalf("DenyHandoff on an absent edge: %v", err)
	}
	if reverse.Changed {
		t.Error("denying an edge that did not exist reported a change")
	}
	if reverse.Event.ID != "" {
		t.Error("a no-op deny appended a system message")
	}

	// The real edge is withdrawn, with its own event.
	gone, _, err := f.s.DenyHandoff(ctx, f.ch.ID, "builder", "reviewer", "")
	if err != nil {
		t.Fatal(err)
	}
	if !gone.Changed || !strings.Contains(gone.Event.Body, "denied") {
		t.Fatalf("deny = changed:%v event:%q", gone.Changed, gone.Event.Body)
	}
	if rules, err = f.s.ListHandoffRules(ctx, f.ch.ID); err != nil || len(rules) != 0 {
		t.Fatalf("rules after deny = %+v (%v), want none", rules, err)
	}
}

// TestAllowingAnEdgeTwiceIsNotAChange: an idempotent configuration script must
// be runnable twice, and the second run must not fill the channel with events
// announcing changes that did not happen.
func TestAllowingAnEdgeTwiceIsNotAChange(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	if _, _, err := f.s.AllowHandoff(ctx, f.ch.ID, "builder", "reviewer", ""); err != nil {
		t.Fatal(err)
	}
	again, _, err := f.s.AllowHandoff(ctx, f.ch.ID, "builder", "reviewer", "")
	if err != nil {
		t.Fatalf("allowing an existing edge failed: %v", err)
	}
	if again.Changed {
		t.Error("allowing an existing edge reported a change")
	}
	if again.Event.ID != "" {
		t.Error("a no-op allow appended a system message")
	}
	rules, err := f.s.ListHandoffRules(ctx, f.ch.ID)
	if err != nil || len(rules) != 1 {
		t.Fatalf("rules = %+v (%v), want exactly one", rules, err)
	}
}

// TestHandoffRuleRequiresBoundRoles: an edge naming a role the channel does not
// bind is a typo that would sit in the ACL looking like a policy.
func TestHandoffRuleRequiresBoundRoles(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	if _, _, err := f.s.AllowHandoff(ctx, f.ch.ID, "builder", "nobody", ""); !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound for an unbound target role", err)
	}
	if _, _, err := f.s.AllowHandoff(ctx, f.ch.ID, "nobody", "builder", ""); !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound for an unbound source role", err)
	}
	// A disabled binding still counts: an edge may legitimately be configured
	// for a role that is temporarily disabled.
	if _, _, err := f.s.SetBindingEnabled(ctx, f.reviewer.ID, false, ""); err != nil {
		t.Fatal(err)
	}
	if _, _, err := f.s.AllowHandoff(ctx, f.ch.ID, "builder", "reviewer", ""); err != nil {
		t.Fatalf("an edge to a disabled binding was refused: %v", err)
	}
}

// TestModeAndLifecycleChangesAreVisible is the design: every change emits a system
// message, and a change to the state a channel is already in is not a change.
func TestModeAndLifecycleChangesAreVisible(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t) // starts in auto

	before := historyBodies(t, f)

	// Already in auto: no event.
	if _, _, err := f.s.SetDispatchMode(ctx, f.ch.ID, model.DispatchAuto, ""); err != nil {
		t.Fatal(err)
	}
	if got := historyBodies(t, f); len(got) != len(before) {
		t.Fatalf("setting the current mode appended %d messages", len(got)-len(before))
	}

	res, _, err := f.s.SetDispatchMode(ctx, f.ch.ID, model.DispatchManual, "")
	if err != nil {
		t.Fatal(err)
	}
	if res.Event.ID == "" || !strings.Contains(res.Event.Body, "manual") {
		t.Fatalf("mode event = %q, want it to name the new mode", res.Event.Body)
	}

	if _, _, err := f.s.SetChannelLifecycle(ctx, f.ch.ID, model.ChannelPaused, ""); err != nil {
		t.Fatal(err)
	}
	bodies := historyBodies(t, f)
	last := bodies[len(bodies)-1]
	if !strings.Contains(last, "paused") {
		t.Fatalf("last message = %q, want the pause event", last)
	}
	// Pausing an already-paused channel says nothing further.
	if _, _, err := f.s.SetChannelLifecycle(ctx, f.ch.ID, model.ChannelPaused, ""); err != nil {
		t.Fatal(err)
	}
	if got := historyBodies(t, f); len(got) != len(bodies) {
		t.Error("pausing a paused channel appended another event")
	}
}

// TestHoldEventReportsHowMuchWorkItCaught: the number of held jobs is the
// number an owner needs to decide whether to go and approve them.
func TestHoldEventReportsHowMuchWorkItCaught(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	// An agent turn that hands off, so there is queued agent-originated work.
	agentMsg, _, err := f.s.AppendMessage(ctx, AppendMessageRequest{
		ChannelID: f.ch.ID, AuthorType: model.AuthorAgent, AuthorID: f.builder.ID,
		Body: "handing over", Mentions: []MentionRequest{mentionTo(f.reviewer, "review")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(agentMsg.Jobs) != 1 {
		t.Fatalf("got %d jobs, want 1", len(agentMsg.Jobs))
	}

	res, _, err := f.s.SetDispatchMode(ctx, f.ch.ID, model.DispatchManual, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(res.HeldJobs) != 1 {
		t.Fatalf("held %d jobs, want 1", len(res.HeldJobs))
	}
	if !strings.Contains(res.Event.Body, "1 queued agent job held") {
		t.Fatalf("event = %q, want it to report the one held job", res.Event.Body)
	}
}

func historyBodies(t *testing.T, f *fixture) []string {
	t.Helper()
	msgs, err := f.s.History(context.Background(), f.ch.ID, 0, 500)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]string, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, m.Body)
	}
	return out
}

package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

type fixture struct {
	s        *Store
	ch       model.Channel
	builder  model.Binding
	reviewer model.Binding
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	ctx := context.Background()
	s := testStore(t)

	ch, _, err := s.CreateChannel(ctx, CreateChannelRequest{
		Name: "project-a", Root: "/p/project-a", DispatchMode: model.DispatchAuto,
	})
	if err != nil {
		t.Fatalf("CreateChannel: %v", err)
	}

	mk := func(role model.Name, p model.Provider) model.Binding {
		b, _, err := s.CreateBinding(ctx, CreateBindingRequest{
			ChannelID: ch.ID, Role: role, Provider: p, Executable: "/usr/bin/" + string(p),
			Config: ConfigRevisionFields{Profile: model.ProfileWorkspace},
		})
		if err != nil {
			t.Fatalf("CreateBinding %s: %v", role, err)
		}
		return b
	}
	return &fixture{s: s, ch: ch, builder: mk("builder", model.ProviderCodex),
		reviewer: mk("reviewer", model.ProviderClaude)}
}

// ownerSay appends an owner message with an optional mention creating a
// queued job.
func (f *fixture) ownerSay(t *testing.T, body string, mentions ...MentionRequest) AppendMessageResult {
	t.Helper()
	res, _, err := f.s.AppendMessage(context.Background(), AppendMessageRequest{
		ChannelID: f.ch.ID, AuthorType: model.AuthorHuman, Body: body, Mentions: mentions,
	})
	if err != nil {
		t.Fatalf("AppendMessage: %v", err)
	}
	return res
}

func mentionTo(b model.Binding, task string) MentionRequest {
	return MentionRequest{
		TargetRole: b.Role, Task: task,
		RequestedPriority: model.PriorityNormal, EffectivePriority: model.PriorityNormal,
		Resolution: model.ResolutionResolved, BindingID: b.ID, JobState: model.JobQueued,
	}
}

// --- Message append, sequence, and chain --------------------------------

func TestAppendMessageAllocatesSequenceAndMintsChain(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	first := f.ownerSay(t, "hello")
	if first.Message.Seq != 1 {
		t.Fatalf("first message seq = %d, want 1", first.Message.Seq)
	}
	second := f.ownerSay(t, "again")
	if second.Message.Seq != 2 {
		t.Fatalf("second message seq = %d, want 2", second.Message.Seq)
	}

	// Every human message mints a new chain, including one creating no job.
	if first.Message.ChainID == second.Message.ChainID {
		t.Fatal("two human messages share a chain; each must mint its own")
	}
	chain, err := f.s.Chain(ctx, first.Message.ChainID)
	if err != nil {
		t.Fatalf("Chain: %v", err)
	}
	if chain.RootMessageID != first.Message.ID {
		t.Fatalf("chain root = %s, want the minting message %s", chain.RootMessageID, first.Message.ID)
	}
	if chain.JobCount != 0 {
		t.Fatalf("chain job_count = %d, want 0 for a message creating no job", chain.JobCount)
	}
}

func TestAppendMessageRejectsOversizedBody(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	// the design: the triggering message is never truncated; an oversized message
	// is rejected before job creation and before a sequence is allocated.
	big := make([]byte, f.ch.Limits.MaxMessageBytes+1)
	for i := range big {
		big[i] = 'x'
	}
	_, _, err := f.s.AppendMessage(ctx, AppendMessageRequest{
		ChannelID: f.ch.ID, AuthorType: model.AuthorHuman, Body: string(big),
	})
	if err == nil {
		t.Fatal("an oversized message was accepted")
	}
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("error = %v, want ErrConflict", err)
	}

	// The refused post must leave no gap in the channel's ordering.
	ch, err := f.s.Channel(ctx, f.ch.ID)
	if err != nil {
		t.Fatal(err)
	}
	if ch.NextSeq != 1 {
		t.Fatalf("next_seq = %d after a rejected post, want 1 (no sequence consumed)", ch.NextSeq)
	}
}

// TestAgentResultAndDownstreamJobAreAtomic is acceptance scenario 2 at the
// store level: an agent's message and its downstream job appear together.
func TestAgentResultAndDownstreamJobAreAtomic(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	root := f.ownerSay(t, "build it", mentionTo(f.builder, "implement"))
	job := root.Jobs[0]

	// The agent finishes and hands off to the reviewer.
	res, _, err := f.s.AppendMessage(ctx, AppendMessageRequest{
		ChannelID:    f.ch.ID,
		AuthorType:   model.AuthorAgent,
		AuthorID:     f.builder.ID,
		Body:         "done, tests pass",
		TriggerJobID: job.ID,
		Mentions:     []MentionRequest{mentionTo(f.reviewer, "review it")},
	})
	if err != nil {
		t.Fatalf("agent append: %v", err)
	}
	if len(res.Jobs) != 1 {
		t.Fatalf("got %d downstream jobs, want 1", len(res.Jobs))
	}

	// Both exist and share the chain; depth incremented by exactly one.
	if res.Message.ChainID != root.Message.ChainID {
		t.Fatal("an agent result minted a new chain; it must inherit")
	}
	if got := res.Jobs[0].HandoffDepth; got != job.HandoffDepth+1 {
		t.Fatalf("downstream depth = %d, want %d", got, job.HandoffDepth+1)
	}
	if _, err := f.s.Message(ctx, res.Message.ID); err != nil {
		t.Fatalf("message missing: %v", err)
	}
	if _, err := f.s.Job(ctx, res.Jobs[0].ID); err != nil {
		t.Fatalf("downstream job missing: %v", err)
	}

	// The chain reserved a slot for each job created in it.
	chain, err := f.s.Chain(ctx, root.Message.ChainID)
	if err != nil {
		t.Fatal(err)
	}
	if chain.JobCount != 2 {
		t.Fatalf("chain job_count = %d, want 2", chain.JobCount)
	}
}

// TestAppendRollsBackEntirelyOnMentionFailure proves the atomicity claim in
// the failing direction: a bad mention must leave no message behind.
func TestAppendRollsBackEntirelyOnMentionFailure(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	before, err := f.s.History(ctx, f.ch.ID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}

	_, _, err = f.s.AppendMessage(ctx, AppendMessageRequest{
		ChannelID: f.ch.ID, AuthorType: model.AuthorHuman, Body: "hi",
		Mentions: []MentionRequest{
			mentionTo(f.builder, "ok"),
			// Resolution says a job exists but no binding is supplied.
			{TargetRole: "reviewer", Resolution: model.ResolutionResolved,
				RequestedPriority: model.PriorityNormal, EffectivePriority: model.PriorityNormal},
		},
	})
	if err == nil {
		t.Fatal("an invalid mention was accepted")
	}

	after, err := f.s.History(ctx, f.ch.ID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(after) != len(before) {
		t.Fatalf("history grew from %d to %d after a failed append", len(before), len(after))
	}
	jobs, err := f.s.ListJobs(ctx, f.ch.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 0 {
		t.Fatalf("a failed append left %d jobs behind", len(jobs))
	}
}

func TestDuplicateMentionTargetRejected(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	// the design: a message may target each role only once.
	_, _, err := f.s.AppendMessage(ctx, AppendMessageRequest{
		ChannelID: f.ch.ID, AuthorType: model.AuthorHuman, Body: "hi",
		Mentions: []MentionRequest{
			mentionTo(f.builder, "first"),
			mentionTo(f.builder, "again"),
		},
	})
	if err == nil {
		t.Fatal("a message targeting the same role twice was accepted")
	}
}

func TestUnresolvedMentionCreatesNoJob(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	// Acceptance scenario 11: an unrouted mention stays visible with a
	// reason and creates no runnable job.
	res := f.ownerSay(t, "who?", MentionRequest{
		TargetRole: "analyst", Task: "x",
		RequestedPriority: model.PriorityNormal, EffectivePriority: model.PriorityNormal,
		Resolution: model.ResolutionUnknownRole, ResolutionDetail: "no binding for role analyst",
	})
	if len(res.Jobs) != 0 {
		t.Fatalf("an unresolved mention created %d jobs", len(res.Jobs))
	}
	mentions, err := f.s.Mentions(ctx, res.Message.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(mentions) != 1 || mentions[0].Resolution != model.ResolutionUnknownRole {
		t.Fatalf("mention not recorded with its reason: %+v", mentions)
	}
	if mentions[0].JobID != "" {
		t.Fatal("an unresolved mention referenced a job")
	}
}

// TestAgentUrgentIsRefusedAtStoreLevel backs up the policy clamp: even if a
// policy bug let an escalated agent mention through, the store refuses it, so
// agent work can never jump ahead of owner work.
func TestAgentUrgentIsRefusedAtStoreLevel(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	root := f.ownerSay(t, "go", mentionTo(f.builder, "work"))

	m := mentionTo(f.reviewer, "urgent!")
	m.RequestedPriority = model.PriorityUrgent
	m.EffectivePriority = model.PriorityUrgent

	_, _, err := f.s.AppendMessage(ctx, AppendMessageRequest{
		ChannelID: f.ch.ID, AuthorType: model.AuthorAgent, AuthorID: f.builder.ID,
		Body: "handing off", TriggerJobID: root.Jobs[0].ID, Mentions: []MentionRequest{m},
	})
	if err == nil {
		t.Fatal("an agent-originated urgent mention was stored with effective priority urgent")
	}
}

// --- Chain limits -------------------------------------------------------

// TestChainJobCountLimitQuarantines covers the design and part of scenario 12.
func TestChainJobCountLimitQuarantines(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	// Shrink the budget so the limit is reachable in a short test.
	if _, err := f.s.db.Exec(
		`UPDATE channels SET max_jobs_per_chain = 2 WHERE id = ?`, f.ch.ID); err != nil {
		t.Fatal(err)
	}

	root := f.ownerSay(t, "start", mentionTo(f.builder, "one"))
	prev := root.Jobs[0]
	if prev.State != model.JobQueued {
		t.Fatalf("first job state = %s, want queued", prev.State)
	}

	// Second job fills the budget.
	step2, _, err := f.s.AppendMessage(ctx, AppendMessageRequest{
		ChannelID: f.ch.ID, AuthorType: model.AuthorAgent, AuthorID: f.builder.ID,
		Body: "handoff", TriggerJobID: prev.ID,
		Mentions: []MentionRequest{mentionTo(f.reviewer, "two")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if step2.Jobs[0].State != model.JobQueued {
		t.Fatalf("second job state = %s, want queued", step2.Jobs[0].State)
	}

	// Third exceeds it and must be recorded as quarantined(limit).
	step3, _, err := f.s.AppendMessage(ctx, AppendMessageRequest{
		ChannelID: f.ch.ID, AuthorType: model.AuthorAgent, AuthorID: f.reviewer.ID,
		Body: "back to you", TriggerJobID: step2.Jobs[0].ID,
		Mentions: []MentionRequest{mentionTo(f.builder, "three")},
	})
	if err != nil {
		t.Fatal(err)
	}
	third := step3.Jobs[0]
	if third.State != model.JobQuarantined || third.QuarantineCause != model.QuarantineLimit {
		t.Fatalf("third job = %s(%s), want quarantined(limit)", third.State, third.QuarantineCause)
	}
	if !step3.ChainExhausted {
		t.Error("the append did not report the chain exhausted")
	}

	// The mention's resolution must agree, so it cannot claim runnable work.
	mentions, err := f.s.Mentions(ctx, step3.Message.ID)
	if err != nil {
		t.Fatal(err)
	}
	if mentions[0].Resolution != model.ResolutionQuarantinedLimit {
		t.Fatalf("mention resolution = %s, want quarantined_limit", mentions[0].Resolution)
	}

	// Acceptance scenario 24: limit quarantine is terminal and override
	// must refuse it.
	if _, _, err := f.s.OverrideJob(ctx, third.ID, "please run it", ""); err == nil {
		t.Fatal("override released a limit-quarantined job")
	}
}

func TestChainDepthLimitQuarantines(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	if _, err := f.s.db.Exec(
		`UPDATE channels SET max_handoff_depth = 1, max_jobs_per_chain = 99 WHERE id = ?`, f.ch.ID); err != nil {
		t.Fatal(err)
	}

	root := f.ownerSay(t, "start", mentionTo(f.builder, "depth 0"))
	if root.Jobs[0].HandoffDepth != 0 {
		t.Fatalf("root job depth = %d, want 0", root.Jobs[0].HandoffDepth)
	}

	d1, _, err := f.s.AppendMessage(ctx, AppendMessageRequest{
		ChannelID: f.ch.ID, AuthorType: model.AuthorAgent, AuthorID: f.builder.ID,
		Body: "hop", TriggerJobID: root.Jobs[0].ID,
		Mentions: []MentionRequest{mentionTo(f.reviewer, "depth 1")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if d1.Jobs[0].State != model.JobQueued {
		t.Fatalf("depth-1 job = %s, want queued (limit is 1)", d1.Jobs[0].State)
	}

	d2, _, err := f.s.AppendMessage(ctx, AppendMessageRequest{
		ChannelID: f.ch.ID, AuthorType: model.AuthorAgent, AuthorID: f.reviewer.ID,
		Body: "hop again", TriggerJobID: d1.Jobs[0].ID,
		Mentions: []MentionRequest{mentionTo(f.builder, "depth 2")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if d2.Jobs[0].State != model.JobQuarantined || d2.Jobs[0].QuarantineCause != model.QuarantineLimit {
		t.Fatalf("depth-2 job = %s(%s), want quarantined(limit)",
			d2.Jobs[0].State, d2.Jobs[0].QuarantineCause)
	}
}

// TestFanOutConsumesOneSlotPerRole covers the design's fan-out accounting.
func TestFanOutConsumesOneSlotPerRole(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	res := f.ownerSay(t, "both of you",
		mentionTo(f.builder, "a"), mentionTo(f.reviewer, "b"))
	if len(res.Jobs) != 2 {
		t.Fatalf("fan-out created %d jobs, want 2", len(res.Jobs))
	}
	chain, err := f.s.Chain(ctx, res.Message.ChainID)
	if err != nil {
		t.Fatal(err)
	}
	if chain.JobCount != 2 {
		t.Fatalf("chain job_count = %d, want 2 (a fan-out of N consumes N slots)", chain.JobCount)
	}
	// Both children keep one chain and the same incremented depth.
	for _, j := range res.Jobs {
		if j.ChainID != res.Message.ChainID {
			t.Error("fan-out child left the chain")
		}
		if j.HandoffDepth != 0 {
			t.Errorf("fan-out child depth = %d, want 0", j.HandoffDepth)
		}
	}
}

// --- Quarantine override ------------------------------------------------

// TestPolicyOverrideRequiresAuditedReason is acceptance scenario 24.
func TestPolicyOverrideRequiresAuditedReason(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	m := mentionTo(f.builder, "suspicious")
	m.Resolution = model.ResolutionQuarantinedPolicy
	m.JobState = model.JobQuarantined
	m.QuarantineCause = model.QuarantinePolicy
	res := f.ownerSay(t, "check this", m)
	job := res.Jobs[0]

	if _, _, err := f.s.OverrideJob(ctx, job.ID, "", ""); err == nil {
		t.Fatal("override succeeded with an empty reason")
	}
	if _, _, err := f.s.OverrideJob(ctx, job.ID, "   ", ""); err == nil {
		t.Fatal("override succeeded with a whitespace-only reason")
	}

	after, _, err := f.s.OverrideJob(ctx, job.ID, "reviewed: quoted example, not live", "")
	if err != nil {
		t.Fatalf("override with a reason failed: %v", err)
	}
	if after.State != model.JobQueued {
		t.Fatalf("job state after override = %s, want queued", after.State)
	}
	if after.QuarantineCause != "" {
		t.Fatalf("quarantine cause survived the override: %q", after.QuarantineCause)
	}
	if after.QueueSeq == 0 {
		t.Fatal("released job got no queue ticket")
	}

	// The reason must be in the audit trail.
	events, err := f.s.JobEvents(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, e := range events {
		if e.Kind == model.JobEventOverride && e.Reason != "" {
			found = true
		}
	}
	if !found {
		t.Fatal("no audited override event was recorded")
	}
}

// --- Scheduler claim ----------------------------------------------------

// TestClaimNextJobOrdering is acceptance scenario 5: three mentions to a busy
// role execute one at a time in deterministic order, and only an owner can
// move work ahead of normal-priority jobs.
func TestClaimNextJobOrdering(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	first := f.ownerSay(t, "one", mentionTo(f.builder, "first")).Jobs[0]
	second := f.ownerSay(t, "two", mentionTo(f.builder, "second")).Jobs[0]

	// An owner urgent mention jumps the normal-priority queue.
	urgent := mentionTo(f.builder, "urgent")
	urgent.RequestedPriority = model.PriorityUrgent
	urgent.EffectivePriority = model.PriorityUrgent
	third := f.ownerSay(t, "three", urgent).Jobs[0]

	want := []model.ID{third.ID, first.ID, second.ID}
	for i, expect := range want {
		got, ok, err := claimNext(ctx, f.s, f.builder.ID)
		if err != nil {
			t.Fatalf("claim %d: %v", i, err)
		}
		if !ok {
			t.Fatalf("claim %d: nothing claimed", i)
		}
		if got.ID != expect {
			t.Fatalf("claim %d = %s, want %s (urgent first, then FIFO)", i, got.ID, expect)
		}
		if got.State != model.JobStarting {
			t.Fatalf("claimed job state = %s, want starting", got.State)
		}

		// While one job is active the binding yields nothing more.
		if _, ok, err := claimNext(ctx, f.s, f.builder.ID); err != nil || ok {
			t.Fatalf("a busy binding yielded a second claim (ok=%v, err=%v)", ok, err)
		}
		// Free the slot for the next iteration.
		if _, err := f.s.db.Exec(
			`UPDATE jobs SET state='completed' WHERE id=?`, got.ID); err != nil {
			t.Fatal(err)
		}
	}
}

// TestConcurrentClaimStartsJobAtMostOnce is acceptance scenario 16.
func TestConcurrentClaimStartsJobAtMostOnce(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	job := f.ownerSay(t, "race me", mentionTo(f.builder, "work")).Jobs[0]

	const workers = 16
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		claims  []model.ID
		errsSet []error
	)
	start := make(chan struct{})
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			got, ok, err := claimNext(ctx, f.s, f.builder.ID)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errsSet = append(errsSet, err)
				return
			}
			if ok {
				claims = append(claims, got.ID)
			}
		}()
	}
	close(start)
	wg.Wait()

	for _, err := range errsSet {
		t.Errorf("claim error: %v", err)
	}
	if len(claims) != 1 {
		t.Fatalf("%d workers claimed the job, want exactly 1", len(claims))
	}
	if claims[0] != job.ID {
		t.Fatalf("claimed %s, want %s", claims[0], job.ID)
	}

	// And the database agrees: exactly one active job for the binding.
	var active int
	if err := f.s.db.QueryRow(
		`SELECT COUNT(*) FROM jobs WHERE binding_id = ? AND state IN ('starting','running')`,
		f.builder.ID).Scan(&active); err != nil {
		t.Fatal(err)
	}
	if active != 1 {
		t.Fatalf("%d active jobs for the binding, want 1", active)
	}
}

// TestTransitionRejectsStaleState isolates the compare-and-set predicate on
// every job transition.
//
// It exists because the concurrency test above cannot reach it: the pool holds
// one connection, so the busy-binding check alone is enough to make two racing
// claims safe there, and removing `AND state = ?` would not fail it. Here the
// caller's view is stale rather than concurrent — the job has already moved —
// which only the CAS can catch. Without it, an approve would force a job that
// is already running back into the queue.
func TestTransitionRejectsStaleState(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	m := mentionTo(f.builder, "task")
	m.JobState = model.JobAwaitingApproval
	job := f.ownerSay(t, "waiting", m).Jobs[0]

	if _, _, err := f.s.ApproveJob(ctx, job.ID, "first"); err != nil {
		t.Fatalf("first approve: %v", err)
	}
	// The job is now queued. A second approve names awaiting_approval as its
	// expected state, which the model considers a legal edge, so only the CAS
	// can refuse it. A distinct key keeps idempotent replay out of the way.
	_, _, err := f.s.ApproveJob(ctx, job.ID, "second")
	if err == nil {
		t.Fatal("approving an already-queued job succeeded; the transition is not a compare-and-set")
	}
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("error = %v, want ErrConflict", err)
	}

	after, err := f.s.Job(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if after.State != model.JobQueued {
		t.Fatalf("state = %s, want it left queued", after.State)
	}

	// The same holds once the job is running: a stale approve must not drag a
	// running turn back into the queue.
	claimed, ok, err := claimNext(ctx, f.s, f.builder.ID)
	if err != nil || !ok {
		t.Fatalf("claim: ok=%v err=%v", ok, err)
	}
	if _, _, err := f.s.ApproveJob(ctx, claimed.ID, "third"); err == nil {
		t.Fatal("a starting job was forced back into the queue by a stale approve")
	}
	running, err := f.s.Job(ctx, claimed.ID)
	if err != nil {
		t.Fatal(err)
	}
	if running.State != model.JobStarting {
		t.Fatalf("state = %s, want it left starting", running.State)
	}

	// A stale transition must leave no audit event behind either.
	events, err := f.s.JobEvents(ctx, claimed.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range events {
		if e.Kind == model.JobEventStateChange && e.ToState == model.JobQueued && e.Seq > 2 {
			t.Fatal("a refused transition still recorded an audit event")
		}
	}

	// The transitions that do not enter queued take a different UPDATE, so
	// their compare-and-set needs its own stale caller. Reject names
	// awaiting_approval, which is a legal edge to rejected, so once the job
	// has been cancelled only the CAS can refuse it.
	m2 := mentionTo(f.reviewer, "task")
	m2.JobState = model.JobAwaitingApproval
	other := f.ownerSay(t, "waiting too", m2).Jobs[0]

	if _, _, err := f.s.CancelJob(ctx, other.ID, "cancel-1"); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if _, _, err := f.s.RejectJob(ctx, other.ID, "reject-1"); err == nil {
		t.Fatal("rejecting an already-cancelled job succeeded; the non-queued transition is not a compare-and-set")
	}
	stale, err := f.s.Job(ctx, other.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stale.State != model.JobCancelled {
		t.Fatalf("state = %s, want it left cancelled", stale.State)
	}
}

func TestClaimSkipsPausedChannel(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	f.ownerSay(t, "queued work", mentionTo(f.builder, "work"))

	if _, _, err := f.s.SetChannelLifecycle(ctx, f.ch.ID, model.ChannelPaused, ""); err != nil {
		t.Fatalf("pause: %v", err)
	}
	// the design: pause prevents all new starts.
	if _, ok, err := claimNext(ctx, f.s, f.builder.ID); err != nil || ok {
		t.Fatalf("a paused channel yielded a claim (ok=%v, err=%v)", ok, err)
	}

	if _, _, err := f.s.SetChannelLifecycle(ctx, f.ch.ID, model.ChannelActive, ""); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if _, ok, err := claimNext(ctx, f.s, f.builder.ID); err != nil || !ok {
		t.Fatalf("resuming did not restore dispatch (ok=%v, err=%v)", ok, err)
	}
}

// TestConcurrentSequenceAllocation proves the channel sequence — the only
// ordering authority — never duplicates under concurrent appends.
func TestConcurrentSequenceAllocation(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	const n = 60
	var wg sync.WaitGroup
	seqs := make([]int64, n)
	errsSet := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			res, _, err := f.s.AppendMessage(ctx, AppendMessageRequest{
				ChannelID: f.ch.ID, AuthorType: model.AuthorHuman,
				Body: fmt.Sprintf("message %d", i),
			})
			if err != nil {
				errsSet[i] = err
				return
			}
			seqs[i] = res.Message.Seq
		}(i)
	}
	wg.Wait()

	seen := map[int64]bool{}
	for i, s := range seqs {
		if errsSet[i] != nil {
			t.Fatalf("append %d: %v", i, errsSet[i])
		}
		if seen[s] {
			t.Fatalf("sequence %d was allocated twice", s)
		}
		seen[s] = true
	}
	for i := int64(1); i <= n; i++ {
		if !seen[i] {
			t.Fatalf("sequence %d was never allocated; the sequence has a gap", i)
		}
	}
}

// --- Dispatch mode ------------------------------------------------------

// TestAutoOffHoldsAgentWorkOnly covers the design and acceptance scenario 4.
func TestAutoOffHoldsAgentWorkOnly(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	ownerJob := f.ownerSay(t, "owner work", mentionTo(f.builder, "owner")).Jobs[0]
	trigger := f.ownerSay(t, "kick off", mentionTo(f.reviewer, "go")).Jobs[0]
	agentRes, _, err := f.s.AppendMessage(ctx, AppendMessageRequest{
		ChannelID: f.ch.ID, AuthorType: model.AuthorAgent, AuthorID: f.reviewer.ID,
		Body: "over to you", TriggerJobID: trigger.ID,
		Mentions: []MentionRequest{mentionTo(f.builder, "agent handoff")},
	})
	if err != nil {
		t.Fatal(err)
	}
	agentJob := agentRes.Jobs[0]

	res, _, err := f.s.SetDispatchMode(ctx, f.ch.ID, model.DispatchManual, "")
	if err != nil {
		t.Fatalf("SetDispatchMode: %v", err)
	}
	if len(res.HeldJobs) != 1 || res.HeldJobs[0] != agentJob.ID {
		t.Fatalf("held jobs = %v, want exactly the agent-originated job %s", res.HeldJobs, agentJob.ID)
	}

	held, err := f.s.Job(ctx, agentJob.ID)
	if err != nil {
		t.Fatal(err)
	}
	if held.State != model.JobAwaitingApproval {
		t.Fatalf("agent job = %s, want awaiting_approval", held.State)
	}
	// An owner-originated job is already an explicit dispatch decision.
	kept, err := f.s.Job(ctx, ownerJob.ID)
	if err != nil {
		t.Fatal(err)
	}
	if kept.State != model.JobQueued {
		t.Fatalf("owner job = %s, want it left queued", kept.State)
	}

	// Turning auto back on must not release held work: the design requires the
	// owner to approve explicitly.
	if _, _, err := f.s.SetDispatchMode(ctx, f.ch.ID, model.DispatchAuto, ""); err != nil {
		t.Fatal(err)
	}
	still, err := f.s.Job(ctx, agentJob.ID)
	if err != nil {
		t.Fatal(err)
	}
	if still.State != model.JobAwaitingApproval {
		t.Fatalf("auto-on released a held job to %s", still.State)
	}
}

func TestApproveRejectRetryCancel(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	mk := func() model.Job {
		m := mentionTo(f.builder, "task")
		m.JobState = model.JobAwaitingApproval
		return f.ownerSay(t, "waiting", m).Jobs[0]
	}

	t.Run("approve queues", func(t *testing.T) {
		j := mk()
		got, _, err := f.s.ApproveJob(ctx, j.ID, "")
		if err != nil {
			t.Fatalf("approve: %v", err)
		}
		if got.State != model.JobQueued {
			t.Fatalf("state = %s, want queued", got.State)
		}
	})

	t.Run("reject is terminal", func(t *testing.T) {
		j := mk()
		got, _, err := f.s.RejectJob(ctx, j.ID, "")
		if err != nil {
			t.Fatalf("reject: %v", err)
		}
		if got.State != model.JobRejected {
			t.Fatalf("state = %s, want rejected", got.State)
		}
		// Scenario 3: rejection never starts the job.
		if _, _, err := f.s.ApproveJob(ctx, j.ID, ""); err == nil {
			t.Fatal("a rejected job was approved")
		}
		if _, _, err := f.s.RetryJob(ctx, j.ID, ""); err == nil {
			t.Fatal("a rejected job was retried")
		}
	})

	t.Run("cancel then retry", func(t *testing.T) {
		j := mk()
		if _, _, err := f.s.CancelJob(ctx, j.ID, ""); err != nil {
			t.Fatalf("cancel: %v", err)
		}
		got, _, err := f.s.RetryJob(ctx, j.ID, "")
		if err != nil {
			t.Fatalf("retry: %v", err)
		}
		if got.State != model.JobQueued {
			t.Fatalf("state after retry = %s, want queued", got.State)
		}
	})

	t.Run("completed cannot be retried", func(t *testing.T) {
		j := mk()
		if _, _, err := f.s.ApproveJob(ctx, j.ID, ""); err != nil {
			t.Fatal(err)
		}
		if _, err := f.s.db.Exec(`UPDATE jobs SET state='completed' WHERE id=?`, j.ID); err != nil {
			t.Fatal(err)
		}
		if _, _, err := f.s.RetryJob(ctx, j.ID, ""); err == nil {
			t.Fatal("a completed job was retried")
		}
	})
}

// TestRetryGetsFreshQueueTicket proves retry does not jump an old job ahead
// of work submitted while it was failing.
func TestRetryGetsFreshQueueTicket(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	old := f.ownerSay(t, "old", mentionTo(f.builder, "old")).Jobs[0]
	if _, _, err := f.s.CancelJob(ctx, old.ID, ""); err != nil {
		t.Fatal(err)
	}
	newer := f.ownerSay(t, "newer", mentionTo(f.builder, "newer")).Jobs[0]

	retried, _, err := f.s.RetryJob(ctx, old.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	if retried.QueueSeq <= newer.QueueSeq {
		t.Fatalf("retried ticket %d is not after the newer job's %d",
			retried.QueueSeq, newer.QueueSeq)
	}
	got, ok, err := claimNext(ctx, f.s, f.builder.ID)
	if err != nil || !ok {
		t.Fatalf("claim: ok=%v err=%v", ok, err)
	}
	if got.ID != newer.ID {
		t.Fatalf("claimed %s, want the newer job %s to run first", got.ID, newer.ID)
	}
}

// --- Idempotency --------------------------------------------------------

// TestIdempotentReplay is acceptance scenario 18 at the store level.
func TestIdempotentReplay(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	req := AppendMessageRequest{
		ChannelID: f.ch.ID, AuthorType: model.AuthorHuman, Body: "only once",
		Key:      "post-1",
		Mentions: []MentionRequest{mentionTo(f.builder, "work")},
	}
	first, replayed, err := f.s.AppendMessage(ctx, req)
	if err != nil {
		t.Fatalf("first append: %v", err)
	}
	if replayed {
		t.Fatal("the first call reported a replay")
	}

	second, replayed, err := f.s.AppendMessage(ctx, req)
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if !replayed {
		t.Fatal("the retry was not reported as a replay")
	}
	if second.Message.ID != first.Message.ID || second.Message.Seq != first.Message.Seq {
		t.Fatalf("retry returned a different message: %s/%d vs %s/%d",
			second.Message.ID, second.Message.Seq, first.Message.ID, first.Message.Seq)
	}
	if len(second.Jobs) != 1 || second.Jobs[0].ID != first.Jobs[0].ID {
		t.Fatal("retry returned a different job")
	}

	// And no duplicate work exists.
	msgs, err := f.s.History(ctx, f.ch.ID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 1 {
		t.Fatalf("%d messages after a retried post, want 1", len(msgs))
	}
	jobs, err := f.s.ListJobs(ctx, f.ch.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 1 {
		t.Fatalf("%d jobs after a retried post, want 1", len(jobs))
	}
}

func TestIdempotentReplayAcrossOperations(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	m := mentionTo(f.builder, "task")
	m.JobState = model.JobAwaitingApproval
	job := f.ownerSay(t, "waiting", m).Jobs[0]

	first, replayed, err := f.s.ApproveJob(ctx, job.ID, "approve-1")
	if err != nil || replayed {
		t.Fatalf("first approve: replayed=%v err=%v", replayed, err)
	}
	second, replayed, err := f.s.ApproveJob(ctx, job.ID, "approve-1")
	if err != nil {
		t.Fatalf("replayed approve returned an error: %v", err)
	}
	if !replayed {
		t.Fatal("the repeated approve was not a replay")
	}
	if second.State != first.State || second.QueueSeq != first.QueueSeq {
		t.Fatal("the replay returned a different job state")
	}

	// Only one state_change into queued should exist in the audit trail.
	events, err := f.s.JobEvents(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	queued := 0
	for _, e := range events {
		if e.Kind == model.JobEventStateChange && e.ToState == model.JobQueued {
			queued++
		}
	}
	if queued != 1 {
		t.Fatalf("%d queued transitions recorded, want 1", queued)
	}
}

func TestIdempotencyKeyIsScopedPerOperation(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	// The same key used by two different operations must not collide: the
	// primary key is (operation, key).
	if _, _, err := f.s.AppendMessage(ctx, AppendMessageRequest{
		ChannelID: f.ch.ID, AuthorType: model.AuthorHuman, Body: "a", Key: "shared",
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := f.s.SetDispatchMode(ctx, f.ch.ID, model.DispatchManual, "shared"); err != nil {
		t.Fatalf("a key reused across operations collided: %v", err)
	}
}

func TestInvalidIdempotencyKeyRejected(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	_, _, err := f.s.AppendMessage(ctx, AppendMessageRequest{
		ChannelID: f.ch.ID, AuthorType: model.AuthorHuman, Body: "x",
		Key: "key with spaces",
	})
	if err == nil {
		t.Fatal("an invalid idempotency key was accepted")
	}
}

// --- Configuration revisions -------------------------------------------

// TestConfigRevisionActivatesImmediatelyWhenIdle covers the simple half of
// acceptance scenario 25.
func TestConfigRevisionActivatesImmediatelyWhenIdle(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	res, _, err := f.s.SetBindingConfig(ctx, f.builder.ID, ConfigRevisionFields{
		Profile: model.ProfileWorkspace, Model: "gpt-5.6-sol", Effort: "high",
	}, "")
	if err != nil {
		t.Fatalf("SetBindingConfig: %v", err)
	}
	if !res.Activated {
		t.Fatal("an idle binding did not activate its revision immediately")
	}
	if res.Revision.Revision != 2 {
		t.Fatalf("revision = %d, want 2", res.Revision.Revision)
	}

	b, err := f.s.Binding(ctx, f.builder.ID)
	if err != nil {
		t.Fatal(err)
	}
	if b.EffectiveConfigRevision != res.Revision.ID {
		t.Fatal("the binding did not adopt the new revision")
	}
	if b.PendingConfigRevision != "" {
		t.Fatal("an immediately activated revision was also left pending")
	}
}

// TestConfigRevisionDefersWhileAttemptRunning is the load-bearing half of
// acceptance scenario 25: a running attempt finishes on its recorded
// revision, and no job observes a partial configuration.
func TestConfigRevisionDefersWhileAttemptRunning(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	job := f.ownerSay(t, "work", mentionTo(f.builder, "do it")).Jobs[0]
	claimed, ok, err := claimNext(ctx, f.s, f.builder.ID)
	if err != nil || !ok {
		t.Fatalf("claim: ok=%v err=%v", ok, err)
	}
	attempt, _, err := f.s.StartAttempt(ctx, StartAttemptRequest{JobID: claimed.ID})
	if err != nil {
		t.Fatalf("StartAttempt: %v", err)
	}
	originalRev := attempt.ConfigRevisionID

	// A queued job waiting behind the running one.
	waiting := f.ownerSay(t, "later", mentionTo(f.builder, "next")).Jobs[0]

	res, _, err := f.s.SetBindingConfig(ctx, f.builder.ID, ConfigRevisionFields{
		Profile: model.ProfileObserve, Model: "gpt-5.5",
	}, "")
	if err != nil {
		t.Fatalf("SetBindingConfig: %v", err)
	}
	if res.Activated {
		t.Fatal("a revision activated while an attempt was running")
	}

	// The running attempt keeps the revision it recorded at start.
	still, err := f.s.Attempt(ctx, attempt.ID)
	if err != nil {
		t.Fatal(err)
	}
	if still.ConfigRevisionID != originalRev {
		t.Fatal("a running attempt's configuration revision changed underneath it")
	}

	// The waiting job received an audit event linking the revision to its
	// chain.
	if len(res.AffectedJobs) == 0 {
		t.Fatal("no affected jobs were audited")
	}
	events, err := f.s.JobEvents(ctx, waiting.ID)
	if err != nil {
		t.Fatal(err)
	}
	linked := false
	for _, e := range events {
		if e.Kind == model.JobEventConfigRevision {
			linked = true
		}
	}
	if !linked {
		t.Fatal("the queued job has no config_revision audit event")
	}

	// Finishing the attempt lets the pending revision activate. It must be
	// acknowledged first: a turn cannot complete if the provider never
	// acknowledged it, so starting -> completed is not a legal edge.
	if err := f.s.AcknowledgeAttempt(ctx, attempt.ID, model.ProcessIdentity{
		PID: 100, PGID: 100, BootID: "boot-1", StartTicks: 5,
	}); err != nil {
		t.Fatalf("AcknowledgeAttempt: %v", err)
	}
	if _, _, err := f.s.CompleteAttempt(ctx, CompleteAttemptRequest{
		AttemptID: attempt.ID, AttemptState: model.AttemptCompleted,
		JobState: model.JobCompleted, Reason: "done",
		ProviderSessionID: "019f94ca-e53e-70e3-9fe4-3e90b0ce0690",
		Result:            &AttemptResultMessage{Body: "done"},
	}); err != nil {
		t.Fatalf("CompleteAttempt: %v", err)
	}
	activated, ok, err := f.s.ActivatePendingConfig(ctx, f.builder.ID)
	if err != nil {
		t.Fatalf("ActivatePendingConfig: %v", err)
	}
	if !ok {
		t.Fatal("the pending revision did not activate after the attempt finished")
	}
	if activated.ID != res.Revision.ID {
		t.Fatal("a different revision activated")
	}

	// The next attempt uses the new revision (the design: every not-yet-started job
	// uses the effective revision at attempt start).
	next, ok, err := claimNext(ctx, f.s, f.builder.ID)
	if err != nil || !ok {
		t.Fatalf("claim next: ok=%v err=%v", ok, err)
	}
	if next.ID != waiting.ID {
		t.Fatalf("claimed %s, want the waiting job", next.ID)
	}
	nextAttempt, _, err := f.s.StartAttempt(ctx, StartAttemptRequest{JobID: next.ID})
	if err != nil {
		t.Fatal(err)
	}
	if nextAttempt.ConfigRevisionID != res.Revision.ID {
		t.Fatal("the next attempt did not adopt the newly activated revision")
	}
	_ = job
}

// TestNewerPendingRevisionSupersedesOlder covers the design's supersede rule.
func TestNewerPendingRevisionSupersedesOlder(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	job := f.ownerSay(t, "work", mentionTo(f.builder, "do it")).Jobs[0]
	if _, _, err := claimNext(ctx, f.s, f.builder.ID); err != nil {
		t.Fatal(err)
	}
	if _, _, err := f.s.StartAttempt(ctx, StartAttemptRequest{JobID: job.ID}); err != nil {
		t.Fatal(err)
	}

	first, _, err := f.s.SetBindingConfig(ctx, f.builder.ID,
		ConfigRevisionFields{Profile: model.ProfileObserve, Model: "a"}, "")
	if err != nil {
		t.Fatal(err)
	}
	second, _, err := f.s.SetBindingConfig(ctx, f.builder.ID,
		ConfigRevisionFields{Profile: model.ProfileObserve, Model: "b"}, "")
	if err != nil {
		t.Fatalf("a second pending revision was refused: %v", err)
	}
	if second.SupersededRevision != first.Revision.ID {
		t.Fatalf("superseded = %s, want the first pending revision %s",
			second.SupersededRevision, first.Revision.ID)
	}

	superseded, err := f.s.ConfigRevision(ctx, first.Revision.ID)
	if err != nil {
		t.Fatal(err)
	}
	if superseded.SupersededAt.IsZero() {
		t.Fatal("the older pending revision was not marked superseded")
	}
	if !superseded.ActivatedAt.IsZero() {
		t.Fatal("a superseded revision must never activate")
	}

	b, err := f.s.Binding(ctx, f.builder.ID)
	if err != nil {
		t.Fatal(err)
	}
	if b.PendingConfigRevision != second.Revision.ID {
		t.Fatal("the binding's pending revision is not the newest")
	}
}

// TestRoleInstructionChangeResetsSession covers the design: a role-instruction
// change requires an explicit session reset so stale instructions cannot
// survive in conversation history. A model or effort change must not.
func TestRoleInstructionChangeResetsSession(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	const session = "019f94ca-e53e-70e3-9fe4-3e90b0ce0685"
	if err := f.s.SetProviderSession(ctx, f.builder.ID, session); err != nil {
		t.Fatal(err)
	}

	// A model/effort change keeps the session: recorded spike evidence shows
	// both providers resume the same session across a model change.
	if _, _, err := f.s.SetBindingConfig(ctx, f.builder.ID,
		ConfigRevisionFields{Profile: model.ProfileWorkspace, Model: "gpt-5.5", Effort: "high"}, ""); err != nil {
		t.Fatal(err)
	}
	b, err := f.s.Binding(ctx, f.builder.ID)
	if err != nil {
		t.Fatal(err)
	}
	if b.ProviderSessionID != session {
		t.Fatalf("a model/effort change reset the session (%q); the design says it must not", b.ProviderSessionID)
	}

	// A role-instruction change does reset it.
	if _, _, err := f.s.SetBindingConfig(ctx, f.builder.ID, ConfigRevisionFields{
		Profile: model.ProfileWorkspace, InstructionsSnapshot: "new role text",
		InstructionsDigest: testDigest, ResetsSession: true,
	}, ""); err != nil {
		t.Fatal(err)
	}
	b, err = f.s.Binding(ctx, f.builder.ID)
	if err != nil {
		t.Fatal(err)
	}
	if b.ProviderSessionID != "" {
		t.Fatalf("a role-instruction change left session %q in place", b.ProviderSessionID)
	}
}

// --- Attempt lifecycle --------------------------------------------------

func TestAttemptLifecycleAndSessionPersistence(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	job := f.ownerSay(t, "work", mentionTo(f.builder, "do it")).Jobs[0]
	if _, _, err := claimNext(ctx, f.s, f.builder.ID); err != nil {
		t.Fatal(err)
	}
	attempt, _, err := f.s.StartAttempt(ctx, StartAttemptRequest{
		JobID: job.ID, ProviderVersion: "0.145.0",
	})
	if err != nil {
		t.Fatalf("StartAttempt: %v", err)
	}
	if attempt.DeliveryID == "" {
		t.Fatal("attempt has no delivery id")
	}

	proc := model.ProcessIdentity{PID: 4242, PGID: 4242, BootID: "boot-1", StartTicks: 99,
		Executable: "/usr/bin/codex"}
	if err := f.s.AcknowledgeAttempt(ctx, attempt.ID, proc); err != nil {
		t.Fatalf("AcknowledgeAttempt: %v", err)
	}
	running, err := f.s.Job(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if running.State != model.JobRunning {
		t.Fatalf("job state = %s, want running", running.State)
	}

	const session = "019f94ca-e53e-70e3-9fe4-3e90b0ce0685"
	done, _, err := f.s.CompleteAttempt(ctx, CompleteAttemptRequest{
		AttemptID: attempt.ID, AttemptState: model.AttemptCompleted,
		JobState: model.JobCompleted, ProviderSessionID: session,
		Usage:  model.Usage{InputTokens: 100, OutputTokens: 20, Available: map[string]bool{"input": true, "output": true}},
		Reason: "structured result validated",
		Result: &AttemptResultMessage{Body: "done"},
	})
	if err != nil {
		t.Fatalf("CompleteAttempt: %v", err)
	}
	if done.Attempt.EndedAt.IsZero() {
		t.Fatal("a terminal attempt has no end time")
	}

	// The session must reach the binding, or the next turn resumes the wrong
	// conversation (scenario 8).
	b, err := f.s.Binding(ctx, f.builder.ID)
	if err != nil {
		t.Fatal(err)
	}
	if b.ProviderSessionID != session {
		t.Fatalf("binding session = %q, want %q", b.ProviderSessionID, session)
	}

	// Unreported usage stays unavailable rather than becoming zero.
	if done.Attempt.Usage.Available["cache_read"] {
		t.Fatal("an unreported cache-read metric was recorded as available")
	}
	if !done.Attempt.Usage.Available["input"] || done.Attempt.Usage.InputTokens != 100 {
		t.Fatal("reported usage was not persisted")
	}
	// The freed slot lets the binding take new work.
	if _, _, err := claimNext(ctx, f.s, f.builder.ID); err != nil {
		t.Fatal(err)
	}
}

func TestAttemptEventsAllocateDurableCursors(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	job := f.ownerSay(t, "work", mentionTo(f.builder, "do it")).Jobs[0]
	if _, _, err := claimNext(ctx, f.s, f.builder.ID); err != nil {
		t.Fatal(err)
	}
	attempt, _, err := f.s.StartAttempt(ctx, StartAttemptRequest{JobID: job.ID})
	if err != nil {
		t.Fatal(err)
	}

	var cursors []int64
	for i := 0; i < 5; i++ {
		e, err := f.s.AppendAttemptEvent(ctx, attempt.ID, model.AttemptEventProgress,
			"stream_event", fmt.Sprintf(`{"delta":%d}`, i))
		if err != nil {
			t.Fatalf("AppendAttemptEvent %d: %v", i, err)
		}
		cursors = append(cursors, e.Cursor)
		if e.Seq != int64(i+1) {
			t.Fatalf("event %d seq = %d, want %d", i, e.Seq, i+1)
		}
	}
	for i := 1; i < len(cursors); i++ {
		if cursors[i] <= cursors[i-1] {
			t.Fatalf("cursor %d (%d) does not increase over %d", i, cursors[i], cursors[i-1])
		}
	}

	// Reconnecting on a cursor must not replay the event already delivered.
	rest, err := f.s.AttemptEventsSince(ctx, attempt.ID, cursors[1], 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(rest) != 3 {
		t.Fatalf("got %d events after cursor %d, want 3", len(rest), cursors[1])
	}
	if rest[0].Cursor <= cursors[1] {
		t.Fatal("resuming replayed the cursor the client had already seen")
	}

	// A withheld event may carry no payload.
	if _, err := f.s.AppendAttemptEvent(ctx, attempt.ID, model.AttemptEventWithheld,
		"stream_event", `{"secret":"AKIAIOSFODNN7EXAMPLE"}`); err == nil {
		t.Fatal("a withheld event was stored with a payload")
	}
}

func TestStartAttemptRequiresStartingJob(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	job := f.ownerSay(t, "work", mentionTo(f.builder, "do it")).Jobs[0]

	// The job is queued, not starting.
	if _, _, err := f.s.StartAttempt(ctx, StartAttemptRequest{JobID: job.ID}); err == nil {
		t.Fatal("an attempt started for a job that was never claimed")
	}
}

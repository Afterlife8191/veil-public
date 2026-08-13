package scheduler

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/provider"
	"github.com/Afterlife8191/veil-public/internal/coordinator/provider/fake"
	"github.com/Afterlife8191/veil-public/internal/coordinator/store"
)

// Acceptance scenario 5: three mentions to a busy role execute one at a time in
// deterministic order, and only an owner can move work ahead of normal work.
func TestBusyBindingSerializesInDeterministicOrder(t *testing.T) {
	h := newHarness(t)
	first := h.say("one", mention(h.builder, "one"))
	second := h.say("two", mention(h.builder, "two"))

	urgent := mention(h.builder, "three")
	urgent.RequestedPriority, urgent.EffectivePriority = model.PriorityUrgent, model.PriorityUrgent
	third := h.say("three", urgent)

	for range 3 {
		h.adapter.Script(h.builder.ID, fake.Turn{Message: "ok"})
	}

	// The owner's urgent message was posted last and runs first; the rest keep
	// their FIFO order behind it.
	want := []model.ID{third.Jobs[0].ID, first.Jobs[0].ID, second.Jobs[0].ID}
	for i, wantID := range want {
		step := h.run(h.builder)
		if step.Job.ID != wantID {
			t.Fatalf("turn %d ran job %s, want %s", i, step.Job.ID, wantID)
		}
	}
	h.idle(h.builder)
}

// A binding with a turn in flight claims nothing else, whatever is queued.
func TestOneActiveJobPerBinding(t *testing.T) {
	h := newHarness(t)
	block := make(chan struct{})
	h.adapter.Script(h.builder.ID, fake.Turn{Block: block}, fake.Turn{Message: "second"})
	h.say("one", mention(h.builder, "one"))
	h.say("two", mention(h.builder, "two"))

	done := make(chan Step, 1)
	go func() {
		step, err := h.s.RunOnce(context.Background(), h.builder.ID)
		if err != nil {
			t.Errorf("RunOnce: %v", err)
		}
		done <- step
	}()

	waitForRunningJob(t, h)
	claim := h.idle(h.builder)
	if claim.Claim.Deferred != store.DeferBindingBusy {
		t.Fatalf("Deferred = %q, want %q", claim.Claim.Deferred, store.DeferBindingBusy)
	}

	close(block)
	<-done
	if step := h.run(h.builder); step.Outcome != model.JobCompleted {
		t.Fatalf("second turn outcome = %s", step.Outcome)
	}
}

// Acceptance scenario 16: two schedulers racing one queued job start it at most
// once. The store's compare-and-set claim is what guarantees it; this proves
// The scheduler does not add a way around it.
func TestConcurrentRunnersStartOneJobAtMostOnce(t *testing.T) {
	h := newHarness(t)
	h.say("only one", mention(h.builder, "work"))
	h.adapter.Script(h.builder.ID, fake.Turn{Message: "ok"})

	const racers = 8
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		ran  int
		errs []error
	)
	start := make(chan struct{})
	for range racers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			step, err := h.s.RunOnce(context.Background(), h.builder.ID)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, err)
				return
			}
			if step.Ran {
				ran++
			}
		}()
	}
	close(start)
	wg.Wait()

	if len(errs) > 0 {
		t.Fatalf("racing claims errored: %v", errs)
	}
	if ran != 1 {
		t.Fatalf("%d of %d racers ran the job; exactly one must", ran, racers)
	}
	// The store's one-active-job index would have refused a second claim, so the
	// stronger statement is about attempts: the job was invoked once.
	jobs, err := h.store.ListJobs(context.Background(), h.ch.ID, "")
	if err != nil {
		t.Fatalf("ListJobs: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("jobs = %d, want 1", len(jobs))
	}
	attempts, err := h.store.Attempts(context.Background(), jobs[0].ID)
	if err != nil {
		t.Fatalf("Attempts: %v", err)
	}
	if len(attempts) != 1 {
		t.Fatalf("the job was invoked %d times; at most once is the guarantee", len(attempts))
	}
}

// Acceptance scenario 3: with auto off an agent handoff waits for approval,
// approval starts it, and rejection never does.
func TestManualModeHoldsAgentHandoffsForApproval(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	h.allow("builder", "reviewer")
	if _, _, err := h.store.SetDispatchMode(ctx, h.ch.ID, model.DispatchManual, ""); err != nil {
		t.Fatalf("SetDispatchMode: %v", err)
	}
	h.adapter.Script(h.builder.ID, fake.Turn{
		Message:  "done",
		Mentions: []provider.Mention{{Role: "reviewer", Task: "review"}},
	})

	// A direct owner mention queues in either mode, because the owner has
	// already made the dispatch decision.
	h.say("@builder build it", mention(h.builder, "build it"))
	h.run(h.builder)

	waiting, err := h.store.ListJobs(ctx, h.ch.ID, model.JobAwaitingApproval)
	if err != nil {
		t.Fatalf("ListJobs: %v", err)
	}
	if len(waiting) != 1 {
		t.Fatalf("awaiting approval = %d, want the agent handoff", len(waiting))
	}
	h.idle(h.reviewer)

	if _, _, err := h.store.ApproveJob(ctx, waiting[0].ID, ""); err != nil {
		t.Fatalf("ApproveJob: %v", err)
	}
	h.adapter.Script(h.reviewer.ID, fake.Turn{Message: "reviewed"})
	if step := h.run(h.reviewer); step.Outcome != model.JobCompleted {
		t.Fatalf("approved job outcome = %s", step.Outcome)
	}
}

func TestRejectedJobNeverRuns(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	h.allow("builder", "reviewer")
	if _, _, err := h.store.SetDispatchMode(ctx, h.ch.ID, model.DispatchManual, ""); err != nil {
		t.Fatalf("SetDispatchMode: %v", err)
	}
	h.adapter.Script(h.builder.ID, fake.Turn{
		Message:  "done",
		Mentions: []provider.Mention{{Role: "reviewer", Task: "review"}},
	})
	h.say("@builder build it", mention(h.builder, "build it"))
	h.run(h.builder)

	waiting, _ := h.store.ListJobs(ctx, h.ch.ID, model.JobAwaitingApproval)
	if _, _, err := h.store.RejectJob(ctx, waiting[0].ID, ""); err != nil {
		t.Fatalf("RejectJob: %v", err)
	}
	h.idle(h.reviewer)
	if got := h.job(waiting[0].ID); got.State != model.JobRejected {
		t.Fatalf("job state = %s, want rejected", got.State)
	}
}

// Acceptance scenario 4: switching auto off holds queued work and does not
// interrupt a running turn.
func TestAutoOffHoldsQueuedWorkWithoutInterruptingTheRunningTurn(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	h.allow("builder", "reviewer")

	block := make(chan struct{})
	h.adapter.Script(h.reviewer.ID, fake.Turn{Block: block, Message: "reviewed"})

	// An agent-originated queued job for the reviewer, plus a running turn.
	h.adapter.Script(h.builder.ID, fake.Turn{
		Message:  "done",
		Mentions: []provider.Mention{{Role: "reviewer", Task: "review"}},
	})
	h.say("@builder build it", mention(h.builder, "build it"))
	h.run(h.builder)

	done := make(chan Step, 1)
	go func() {
		step, err := h.s.RunOnce(context.Background(), h.reviewer.ID)
		if err != nil {
			t.Errorf("RunOnce: %v", err)
		}
		done <- step
	}()
	waitForRunningJob(t, h)

	// A second agent handoff, queued behind the running one.
	h.adapter.Script(h.builder.ID, fake.Turn{
		Message:  "and again",
		Mentions: []provider.Mention{{Role: "reviewer", Task: "review again"}},
	})
	h.say("@builder build more", mention(h.builder, "build more"))
	h.run(h.builder)

	res, _, err := h.store.SetDispatchMode(ctx, h.ch.ID, model.DispatchManual, "")
	if err != nil {
		t.Fatalf("SetDispatchMode: %v", err)
	}
	if len(res.HeldJobs) == 0 {
		t.Fatal("auto off held nothing; the queued agent job should have moved to awaiting approval")
	}

	close(block)
	step := <-done
	if step.Outcome != model.JobCompleted {
		t.Fatalf("the running turn was disturbed: %s", step.Outcome)
	}
	h.idle(h.reviewer)
}

// A denied tool is a visible job outcome the owner resolves by changing policy
// and retrying.
func TestBlockedAndFailedTurnsRecordTheirOutcome(t *testing.T) {
	cases := []struct {
		name    string
		turn    fake.Turn
		want    model.JobState
		attempt model.AttemptState
	}{
		{
			name: "denied tool",
			turn: fake.Turn{Outcome: provider.OutcomeBlocked, Failure: &provider.Failure{
				Class: provider.FailurePermanent, Code: "tool_denied", Message: "Write is not permitted",
			}},
			want: model.JobBlocked, attempt: model.AttemptBlocked,
		},
		{
			name: "provider failure",
			turn: fake.Turn{Outcome: provider.OutcomeFailed, Failure: &provider.Failure{
				Class: provider.FailureQuota, Code: "quota", Message: "monthly allowance exhausted",
			}},
			want: model.JobFailed, attempt: model.AttemptFailed,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.adapter.Script(h.builder.ID, tc.turn)
			said := h.say("go", mention(h.builder, "go"))

			step := h.run(h.builder)
			if step.Outcome != tc.want {
				t.Fatalf("outcome = %s, want %s", step.Outcome, tc.want)
			}
			attempts, err := h.store.Attempts(context.Background(), said.Jobs[0].ID)
			if err != nil {
				t.Fatalf("Attempts: %v", err)
			}
			if len(attempts) != 1 || attempts[0].State != tc.attempt {
				t.Fatalf("attempt = %+v, want state %s", attempts, tc.attempt)
			}
			// No message: inventing one would put coordinator prose in the
			// channel under the agent's name.
			for _, m := range h.history() {
				if m.AuthorType == model.AuthorAgent {
					t.Fatalf("a %s turn produced an agent message: %q", tc.name, m.Body)
				}
			}

			// the design: an owner may retry, and the retry re-enters queued.
			if _, _, err := h.store.RetryJob(context.Background(), said.Jobs[0].ID, ""); err != nil {
				t.Fatalf("RetryJob: %v", err)
			}
			h.adapter.Script(h.builder.ID, fake.Turn{Message: "second time"})
			if step := h.run(h.builder); step.Outcome != model.JobCompleted {
				t.Fatalf("retry outcome = %s", step.Outcome)
			}
			attempts, _ = h.store.Attempts(context.Background(), said.Jobs[0].ID)
			if len(attempts) != 2 {
				t.Fatalf("retry created %d attempts, want 2 under the same job", len(attempts))
			}
		})
	}
}

// the design: cancelling a running job interrupts the turn, and the outcome is
// recorded by the turn's own completion rather than by a second writer.
func TestCancelInterruptsARunningTurn(t *testing.T) {
	h := newHarness(t)
	block := make(chan struct{})
	defer close(block)
	h.adapter.Script(h.builder.ID, fake.Turn{Block: block})
	said := h.say("go", mention(h.builder, "go"))

	done := make(chan Step, 1)
	go func() {
		step, err := h.s.RunOnce(context.Background(), h.builder.ID)
		if err != nil {
			t.Errorf("RunOnce: %v", err)
		}
		done <- step
	}()
	waitForRunningJob(t, h)

	interrupted, err := h.s.CancelJob(context.Background(), said.Jobs[0].ID)
	if err != nil {
		t.Fatalf("CancelJob: %v", err)
	}
	if !interrupted {
		t.Fatal("CancelJob did not report interrupting the in-flight turn")
	}

	step := <-done
	if step.Outcome != model.JobCancelled {
		t.Fatalf("outcome = %s, want cancelled", step.Outcome)
	}
	// the design: the provider session is retained unless the provider reports it
	// invalid, so a cancel does not silently start the next turn in a new
	// conversation.
	if got := h.job(said.Jobs[0].ID); got.State != model.JobCancelled {
		t.Fatalf("job state = %s", got.State)
	}
}

// Cancelling a job with no turn in flight is the store's business, and the
// scheduler says so rather than pretending to have done something.
func TestCancelReportsNoInFlightTurn(t *testing.T) {
	h := newHarness(t)
	said := h.say("go", mention(h.builder, "go"))
	interrupted, err := h.s.CancelJob(context.Background(), said.Jobs[0].ID)
	if err != nil {
		t.Fatalf("CancelJob: %v", err)
	}
	if interrupted {
		t.Fatal("a queued job has no turn to interrupt")
	}
}

// Acceptance scenario 25: a configuration change during a running attempt lets
// that attempt finish on its recorded revision, then activates and restarts the
// worker. Every not-yet-started job uses the new revision.
func TestConfigRevisionActivatesAfterTheRunningAttempt(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)

	block := make(chan struct{})
	h.adapter.Script(h.builder.ID, fake.Turn{Block: block}, fake.Turn{Message: "second"})
	h.say("one", mention(h.builder, "one"))
	h.say("two", mention(h.builder, "two"))

	before, err := h.store.Binding(ctx, h.builder.ID)
	if err != nil {
		t.Fatalf("Binding: %v", err)
	}

	done := make(chan Step, 1)
	go func() {
		step, err := h.s.RunOnce(context.Background(), h.builder.ID)
		if err != nil {
			t.Errorf("RunOnce: %v", err)
		}
		done <- step
	}()
	waitForRunningJob(t, h)

	res, _, err := h.store.SetBindingConfig(ctx, h.builder.ID, store.ConfigRevisionFields{
		Profile: model.ProfileWorkspace,
		Model:   "opus",
	}, "")
	if err != nil {
		t.Fatalf("SetBindingConfig: %v", err)
	}
	if res.Activated {
		t.Fatal("a revision must stay pending while an attempt is running")
	}

	close(block)
	first := <-done
	if first.Attempt.ConfigRevisionID != before.EffectiveConfigRevision {
		t.Fatalf("the running attempt recorded revision %s, want the one it started under %s",
			first.Attempt.ConfigRevisionID, before.EffectiveConfigRevision)
	}

	// The pending revision activates once the attempt finishes.
	after, err := h.store.Binding(ctx, h.builder.ID)
	if err != nil {
		t.Fatalf("Binding: %v", err)
	}
	if after.EffectiveConfigRevision == before.EffectiveConfigRevision {
		t.Fatal("the pending revision did not activate after the attempt finished")
	}
	if after.PendingConfigRevision != "" {
		t.Fatalf("a pending revision remains: %s", after.PendingConfigRevision)
	}

	second := h.run(h.builder)
	if second.Attempt.ConfigRevisionID != after.EffectiveConfigRevision {
		t.Fatalf("the next job ran under %s, want the new revision %s",
			second.Attempt.ConfigRevisionID, after.EffectiveConfigRevision)
	}
	// The worker restarted under the new revision, and the adapter saw the
	// configured model.
	calls := h.adapter.Calls()
	last := calls[len(calls)-1]
	if last.Model != "opus" {
		t.Fatalf("the adapter ran under model %q, want the new revision's", last.Model)
	}
	// A model change does not reset the provider session.
	if last.ResumedSession == "" {
		t.Fatal("a model change must not reset the provider session")
	}
}

// Acceptance scenario 21, the execution half: a rollover summary runs as a
// persisted system job and the session it replaced is retired.
func TestRolloverSummaryRunsAndRetiresTheSession(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)

	h.adapter.Script(h.builder.ID, fake.Turn{Message: "first turn"})
	said := h.say("start the work", mention(h.builder, "work"))
	h.run(h.builder)

	binding, err := h.store.Binding(ctx, h.builder.ID)
	if err != nil {
		t.Fatalf("Binding: %v", err)
	}
	established := binding.ProviderSessionID
	if established == "" {
		t.Fatal("the first turn established no session")
	}

	system, _, err := h.store.CreateSystemJob(ctx, store.CreateSystemJobRequest{
		BindingID: h.builder.ID,
		Task:      model.SystemTaskRolloverSummary,
		ChainID:   said.Message.ChainID,
		Reason:    "context threshold reached",
	})
	if err != nil {
		t.Fatalf("CreateSystemJob: %v", err)
	}

	h.adapter.Script(h.builder.ID, fake.Turn{Message: "handoff summary: the work so far"})
	step := h.run(h.builder)
	if step.Job.ID != system.ID {
		t.Fatalf("ran %s, want the rollover %s", step.Job.ID, system.ID)
	}
	if step.Outcome != model.JobCompleted {
		t.Fatalf("rollover outcome = %s", step.Outcome)
	}

	// The summary is a visible channel artifact.
	msgs := h.history()
	last := msgs[len(msgs)-1]
	if !strings.Contains(last.Body, "handoff summary") {
		t.Fatalf("the summary was not posted: %q", last.Body)
	}

	// And the retired session is cleared, so the next turn opens a new one.
	binding, err = h.store.Binding(ctx, h.builder.ID)
	if err != nil {
		t.Fatalf("Binding: %v", err)
	}
	if binding.ProviderSessionID != "" {
		t.Fatalf("the rolled-over session %q was not cleared", binding.ProviderSessionID)
	}

	h.adapter.Script(h.builder.ID, fake.Turn{Message: "after the rollover"})
	h.say("next", mention(h.builder, "next"))
	h.run(h.builder)

	binding, _ = h.store.Binding(ctx, h.builder.ID)
	if binding.ProviderSessionID == established {
		t.Fatal("the turn after a rollover resumed the retired conversation")
	}
	if binding.ProviderSessionID == "" {
		t.Fatal("the turn after a rollover established no session")
	}
}

// The rollover prompt must ask for a handoff artifact, and must not invite the
// summary to hand off to a role — that would turn housekeeping into work.
func TestRolloverPromptAsksForAHandoffArtifact(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	h.adapter.Script(h.builder.ID, fake.Turn{Message: "first"})
	said := h.say("start", mention(h.builder, "work"))
	h.run(h.builder)

	if _, _, err := h.store.CreateSystemJob(ctx, store.CreateSystemJobRequest{
		BindingID: h.builder.ID, Task: model.SystemTaskRolloverSummary,
		ChainID: said.Message.ChainID,
	}); err != nil {
		t.Fatalf("CreateSystemJob: %v", err)
	}
	h.adapter.Script(h.builder.ID, fake.Turn{Message: "summary"})
	h.run(h.builder)

	calls := h.adapter.Calls()
	envelope := calls[len(calls)-1].Envelope
	if !strings.Contains(envelope, "rolling this role's provider session over") {
		t.Fatalf("the rollover prompt did not reach the adapter:\n%s", envelope)
	}
	if !strings.Contains(envelope, "Do not mention any role") {
		t.Fatal("the rollover prompt must not invite a handoff")
	}
}

// Acceptance scenario 12: an allowed cycle reaches the persisted chain limit
// and stops without starting another turn.
func TestLegalHandoffCycleStopsAtTheChainLimit(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	h.allow("builder", "reviewer")
	h.allow("reviewer", "builder")

	// A tight chain so the cycle terminates quickly and visibly.
	limits := model.DefaultLimits()
	limits.MaxHandoffDepth = 3
	limits.MaxJobsPerChain = 4
	ch, _, err := h.store.CreateChannel(ctx, store.CreateChannelRequest{
		Name: "tight", Root: "/p/tight", DispatchMode: model.DispatchAuto, Limits: limits,
	})
	if err != nil {
		t.Fatalf("CreateChannel: %v", err)
	}
	mk := func(role model.Name) model.Binding {
		b, _, err := h.store.CreateBinding(ctx, store.CreateBindingRequest{
			ChannelID: ch.ID, Role: role, Provider: model.ProviderClaude,
			Executable: "/usr/bin/claude",
			Config:     store.ConfigRevisionFields{Profile: model.ProfileWorkspace},
		})
		if err != nil {
			t.Fatalf("CreateBinding: %v", err)
		}
		return b
	}
	a, i := mk("builder"), mk("reviewer")
	for _, e := range [][2]model.Name{{"builder", "reviewer"}, {"reviewer", "builder"}} {
		if _, _, err := h.store.AllowHandoff(ctx, ch.ID, e[0], e[1], ""); err != nil {
			t.Fatalf("AllowHandoff: %v", err)
		}
	}

	// Each turn hands back to the other role, forever if nothing stopped it.
	for range 12 {
		h.adapter.Script(a.ID, fake.Turn{
			Message:  "over to you",
			Mentions: []provider.Mention{{Role: "reviewer", Task: "your turn"}},
		})
		h.adapter.Script(i.ID, fake.Turn{
			Message:  "back to you",
			Mentions: []provider.Mention{{Role: "builder", Task: "your turn"}},
		})
	}

	if _, _, err := h.store.AppendMessage(ctx, store.AppendMessageRequest{
		ChannelID: ch.ID, AuthorType: model.AuthorHuman, Body: "start the loop",
		Mentions: []store.MentionRequest{mention(a, "start")},
	}); err != nil {
		t.Fatalf("AppendMessage: %v", err)
	}

	// Drive both bindings until neither has work. The bound is generous and the
	// point is that it terminates well inside it.
	turns := 0
	for range 40 {
		progressed := false
		for _, b := range []model.Binding{a, i} {
			step, err := h.s.RunOnce(ctx, b.ID)
			if err != nil {
				t.Fatalf("RunOnce: %v", err)
			}
			if step.Ran {
				progressed, turns = true, turns+1
			}
		}
		if !progressed {
			break
		}
	}
	if turns == 0 {
		t.Fatal("the cycle never started")
	}
	if turns > limits.MaxJobsPerChain {
		t.Fatalf("the cycle ran %d turns against a chain job limit of %d",
			turns, limits.MaxJobsPerChain)
	}

	quarantined, err := h.store.ListJobs(ctx, ch.ID, model.JobQuarantined)
	if err != nil {
		t.Fatalf("ListJobs: %v", err)
	}
	if len(quarantined) == 0 {
		t.Fatal("the cycle stopped without recording a limit quarantine")
	}
	for _, j := range quarantined {
		if j.QuarantineCause != model.QuarantineLimit {
			t.Fatalf("job %s quarantined for %q, want limit", j.ID, j.QuarantineCause)
		}
	}
	// the design: a limit quarantine is terminal and the override must refuse it.
	_, _, err = h.store.OverrideJob(ctx, quarantined[0].ID, "let it through", "")
	if err == nil {
		t.Fatal("override accepted a limit quarantine; it is terminal (scenario 24)")
	}
	if !errors.Is(err, model.ErrIllegalTransition) {
		t.Fatalf("err = %v, want an illegal-transition refusal", err)
	}
}

// --- The background loop ------------------------------------------------

func TestLoopRunsQueuedWorkAndStopsCleanly(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	for range 3 {
		h.adapter.Script(h.builder.ID, fake.Turn{Message: "ok"})
	}
	h.say("one", mention(h.builder, "one"))
	h.say("two", mention(h.builder, "two"))
	h.say("three", mention(h.builder, "three"))

	if err := h.s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitFor(t, "three completed jobs", func() bool {
		jobs, err := h.store.ListJobs(ctx, h.ch.ID, model.JobCompleted)
		return err == nil && len(jobs) == 3
	})

	stopCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := h.s.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	// Stop is idempotent and safe to repeat.
	if err := h.s.Stop(context.Background()); err != nil {
		t.Fatalf("second Stop: %v", err)
	}
}

// A clean stop waits for the in-flight turn rather than abandoning it.
func TestStopWaitsForTheRunningTurn(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	block := make(chan struct{})
	h.adapter.Script(h.builder.ID, fake.Turn{Block: block, Message: "finished during shutdown"})
	said := h.say("go", mention(h.builder, "go"))

	if err := h.s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitForRunningJob(t, h)

	stopped := make(chan error, 1)
	go func() { stopped <- h.s.Stop(context.Background()) }()

	// Stop must still be waiting: nothing has released the turn.
	select {
	case err := <-stopped:
		t.Fatalf("Stop returned while a turn was in flight: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(block)
	if err := <-stopped; err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if got := h.job(said.Jobs[0].ID); got.State != model.JobCompleted {
		t.Fatalf("job state = %s; a clean stop must let the turn commit", got.State)
	}
}

// A stop whose deadline expires interrupts the turn and records it as
// interrupted: Veil stopped while a provider was working and cannot
// promise what happened.
func TestStopUnderDeadlineInterruptsTheTurn(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	block := make(chan struct{})
	defer close(block)
	h.adapter.Script(h.builder.ID, fake.Turn{Block: block})
	said := h.say("go", mention(h.builder, "go"))

	if err := h.s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitForRunningJob(t, h)

	stopCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	err := h.s.Stop(stopCtx)
	if err == nil {
		t.Fatal("a stop that had to interrupt a turn must say so")
	}
	if !strings.Contains(err.Error(), "interrupted") {
		t.Fatalf("err = %v", err)
	}
	// the design: interrupted, not cancelled. Nobody asked for this turn to stop —
	// Veil ran out of time and no longer knows what the provider did.
	waitFor(t, "the interrupted attempt to be recorded", func() bool {
		return h.job(said.Jobs[0].ID).State == model.JobInterrupted
	})
	attempts, err := h.store.Attempts(context.Background(), said.Jobs[0].ID)
	if err != nil {
		t.Fatalf("Attempts: %v", err)
	}
	if len(attempts) != 1 || attempts[0].State != model.AttemptInterrupted {
		t.Fatalf("attempt = %+v, want interrupted", attempts)
	}
	// the design: an interrupted job never auto-retries.
	if h.job(said.Jobs[0].ID).State != model.JobInterrupted {
		t.Fatal("the interrupted job was retried automatically")
	}
}

// Different bindings run concurrently; only one turn per binding at a time.
func TestBindingsRunConcurrently(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	blockA, blockI := make(chan struct{}), make(chan struct{})
	h.adapter.Script(h.builder.ID, fake.Turn{Block: blockA, Message: "a"})
	h.adapter.Script(h.reviewer.ID, fake.Turn{Block: blockI, Message: "i"})
	h.say("both", mention(h.builder, "a"), mention(h.reviewer, "i"))

	if err := h.s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = h.s.Stop(context.Background()) }()

	waitFor(t, "both bindings to be running", func() bool {
		jobs, err := h.store.ListJobs(ctx, h.ch.ID, model.JobRunning)
		return err == nil && len(jobs) == 2
	})
	close(blockA)
	close(blockI)
	waitFor(t, "both jobs to complete", func() bool {
		jobs, err := h.store.ListJobs(ctx, h.ch.ID, model.JobCompleted)
		return err == nil && len(jobs) == 2
	})
}

// --- helpers ------------------------------------------------------------

// waitForRunningJob blocks until some job in the channel is running.
//
// It polls the database rather than sleeping a fixed interval: the state it
// waits for is a committed row, so the condition is exact and the test cannot
// pass by having waited long enough.
func waitForRunningJob(t *testing.T, h *harness) {
	t.Helper()
	waitFor(t, "a running job", func() bool {
		jobs, err := h.store.ListJobs(context.Background(), h.ch.ID, model.JobRunning)
		return err == nil && len(jobs) > 0
	})
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

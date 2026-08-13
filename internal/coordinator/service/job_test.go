package service

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/store"
)

// recordingDispatcher stands in for the scheduler.
//
// The service's whole responsibility here is deciding *when* to signal, so a
// recorder is the right double: a real scheduler would answer the question by
// running work, which is the scheduler's own tests' job.
type recordingDispatcher struct {
	mu sync.Mutex
	// woken is every binding signalled, in order.
	woken []model.ID
	// cancelled is every job an interrupt was requested for.
	cancelled []model.ID
	// interrupt is what CancelJob reports.
	interrupt bool
	err       error
}

func (d *recordingDispatcher) Wake(bindingID model.ID) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.woken = append(d.woken, bindingID)
}

func (d *recordingDispatcher) CancelJob(_ context.Context, jobID model.ID) (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.cancelled = append(d.cancelled, jobID)
	return d.interrupt, d.err
}

func (d *recordingDispatcher) wokeFor(id model.ID) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, b := range d.woken {
		if b == id {
			return true
		}
	}
	return false
}

func (d *recordingDispatcher) wakeCount() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.woken)
}

// A message that creates runnable work signals the binding that must run it;
// nothing else does. A queued job nobody told the scheduler about would sit
// until an unrelated event woke it.
func TestSayWakesTheBindingItQueuedWorkFor(t *testing.T) {
	ctx := context.Background()
	d := &recordingDispatcher{}
	c, binding := newDispatchFixture(t, d)

	out, _, err := c.Say(ctx, SayRequest{
		ChannelID: binding.ChannelID,
		Body:      "@builder build it",
		Mentions:  []model.Name{"builder"},
		Key:       "say-1",
	})
	if err != nil {
		t.Fatalf("Say: %v", err)
	}
	if len(out.Jobs) != 1 {
		t.Fatalf("jobs = %d", len(out.Jobs))
	}
	if !d.wokeFor(binding.ID) {
		t.Fatal("the binding with queued work was not woken")
	}

	// A replay created nothing, so there is nothing new to run.
	before := d.wakeCount()
	if _, replayed, err := c.Say(ctx, SayRequest{
		ChannelID: binding.ChannelID,
		Body:      "@builder build it",
		Mentions:  []model.Name{"builder"},
		Key:       "say-1",
	}); err != nil || !replayed {
		t.Fatalf("replay: replayed=%v err=%v", replayed, err)
	}
	if d.wakeCount() != before {
		t.Fatal("a replayed post woke the scheduler for work it did not create")
	}
}

// A message with no runnable mention wakes nothing.
func TestSayWithoutWorkWakesNothing(t *testing.T) {
	d := &recordingDispatcher{}
	c, binding := newDispatchFixture(t, d)

	if _, _, err := c.Say(context.Background(), SayRequest{
		ChannelID: binding.ChannelID, Body: "just thinking out loud", Key: "say-quiet",
	}); err != nil {
		t.Fatalf("Say: %v", err)
	}
	if d.wakeCount() != 0 {
		t.Fatalf("a message creating no work woke %d bindings", d.wakeCount())
	}
}

// Releasing a quarantine makes work runnable, so it must signal too — this is
// the half of acceptance scenario 24 that decides whether the released job ever
// actually runs.
func TestOverrideWakesTheReleasedBinding(t *testing.T) {
	ctx := context.Background()
	d := &recordingDispatcher{}
	c, binding := newDispatchFixture(t, d)

	out, _, err := c.store.AppendMessage(ctx, store.AppendMessageRequest{
		ChannelID: binding.ChannelID, AuthorType: model.AuthorHuman, Body: "held",
		Mentions: []store.MentionRequest{{
			TargetRole: binding.Role, Task: "held work",
			RequestedPriority: model.PriorityNormal, EffectivePriority: model.PriorityNormal,
			Resolution: model.ResolutionQuarantinedPolicy, BindingID: binding.ID,
			JobState: model.JobQuarantined, QuarantineCause: model.QuarantinePolicy,
		}},
	})
	if err != nil {
		t.Fatalf("AppendMessage: %v", err)
	}

	res, _, err := c.OverrideJob(ctx, out.Jobs[0].ID, "checked by hand", "override-1")
	if err != nil {
		t.Fatalf("OverrideJob: %v", err)
	}
	if res.Job.State != model.JobQueued {
		t.Fatalf("state = %s", res.Job.State)
	}
	if !d.wokeFor(binding.ID) {
		t.Fatal("the released binding was not woken")
	}
}

// A rejected job is terminal, so nothing should be asked to run it.
func TestRejectWakesNothing(t *testing.T) {
	ctx := context.Background()
	d := &recordingDispatcher{}
	c, binding := newDispatchFixture(t, d)

	out, _, err := c.store.AppendMessage(ctx, store.AppendMessageRequest{
		ChannelID: binding.ChannelID, AuthorType: model.AuthorHuman, Body: "waiting",
		Mentions: []store.MentionRequest{{
			TargetRole: binding.Role, Task: "waiting work",
			RequestedPriority: model.PriorityNormal, EffectivePriority: model.PriorityNormal,
			Resolution: model.ResolutionResolved, BindingID: binding.ID,
			JobState: model.JobAwaitingApproval,
		}},
	})
	if err != nil {
		t.Fatalf("AppendMessage: %v", err)
	}
	if _, _, err := c.RejectJob(ctx, out.Jobs[0].ID, "reject-1"); err != nil {
		t.Fatalf("RejectJob: %v", err)
	}
	if d.wakeCount() != 0 {
		t.Fatalf("rejecting a job woke %d bindings", d.wakeCount())
	}
}

// the design: a running job's cancellation is a request plus an interrupt. The store
// must not move the job — the turn's own completion does that — and the caller
// must be told the outcome is still coming.
func TestCancelRunningJobRequestsAnInterrupt(t *testing.T) {
	ctx := context.Background()
	d := &recordingDispatcher{interrupt: true}
	c, binding := newDispatchFixture(t, d)

	job := seedRunningJob(t, c, binding)
	res, _, err := c.CancelJob(ctx, job.ID, "cancel-1")
	if err != nil {
		t.Fatalf("CancelJob: %v", err)
	}
	if !res.Interrupted {
		t.Fatal("a running turn's cancellation must report the interrupt")
	}
	if res.Job.State != model.JobRunning {
		t.Fatalf("state = %s; the turn's own completion records the outcome", res.Job.State)
	}
	if len(d.cancelled) != 1 || d.cancelled[0] != job.ID {
		t.Fatalf("interrupts requested = %v", d.cancelled)
	}

	// The request is audited even though the state did not move, so the trail
	// explains why the turn stopped.
	events, err := c.store.JobEvents(ctx, job.ID)
	if err != nil {
		t.Fatalf("JobEvents: %v", err)
	}
	var noted bool
	for _, e := range events {
		if e.Kind == model.JobEventNote && e.ActorType == model.AuthorHuman {
			noted = true
		}
	}
	if !noted {
		t.Fatalf("the cancellation request was not audited: %+v", events)
	}
}

// A coordinator with no scheduler cannot interrupt anything, and says so rather
// than reporting a cancellation that will never happen.
func TestCancelRunningJobWithoutASchedulerReportsUnavailable(t *testing.T) {
	ctx := context.Background()
	c, binding := newDispatchFixture(t, nil)
	job := seedRunningJob(t, c, binding)

	_, _, err := c.CancelJob(ctx, job.ID, "cancel-1")
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("err = %v, want ErrUnavailable", err)
	}
}

// newDispatchFixture builds a coordinator with one channel and one binding,
// wired to the supplied dispatcher. A nil dispatcher models a coordinator with
// no scheduler.
func newDispatchFixture(t *testing.T, d Dispatcher) (*Coordinator, model.Binding) {
	t.Helper()
	ctx := context.Background()
	opts := Options{}
	if d != nil {
		opts.Dispatcher = d
	}
	c := newCoordinator(t, opts)

	ch, _, err := c.CreateChannel(ctx, CreateChannelRequest{
		Name: "project-a", Root: t.TempDir(), DispatchMode: model.DispatchAuto,
	})
	if err != nil {
		t.Fatalf("CreateChannel: %v", err)
	}
	binding, _, err := c.AddAgent(ctx, AddAgentRequest{
		ChannelID: ch.ID, Role: "builder", Provider: model.ProviderClaude,
	})
	if err != nil {
		t.Fatalf("AddAgent: %v", err)
	}
	return c, binding
}

// seedRunningJob drives a job to running without a provider.
//
// It walks the same store operations the scheduler does — claim, start the
// attempt, acknowledge it — because `running` is not a state any shortcut can
// fabricate: the one-active-job index and the attempt/job pairing both have to
// be satisfied for the state to be real.
func seedRunningJob(t *testing.T, c *Coordinator, binding model.Binding) model.Job {
	t.Helper()
	ctx := context.Background()

	out, _, err := c.store.AppendMessage(ctx, store.AppendMessageRequest{
		ChannelID: binding.ChannelID, AuthorType: model.AuthorHuman, Body: "go",
		Mentions: []store.MentionRequest{{
			TargetRole: binding.Role, Task: "go",
			RequestedPriority: model.PriorityNormal, EffectivePriority: model.PriorityNormal,
			Resolution: model.ResolutionResolved, BindingID: binding.ID,
			JobState: model.JobQueued,
		}},
	})
	if err != nil {
		t.Fatalf("AppendMessage: %v", err)
	}
	claim, err := c.store.ClaimNextJob(ctx, binding.ID)
	if err != nil || !claim.Claimed {
		t.Fatalf("ClaimNextJob: %+v %v", claim, err)
	}
	attempt, _, err := c.store.StartAttempt(ctx, store.StartAttemptRequest{JobID: claim.Job.ID})
	if err != nil {
		t.Fatalf("StartAttempt: %v", err)
	}
	if err := c.store.AcknowledgeAttempt(ctx, attempt.ID, model.ProcessIdentity{}); err != nil {
		t.Fatalf("AcknowledgeAttempt: %v", err)
	}
	job, err := c.store.Job(ctx, out.Jobs[0].ID)
	if err != nil {
		t.Fatalf("Job: %v", err)
	}
	return job
}

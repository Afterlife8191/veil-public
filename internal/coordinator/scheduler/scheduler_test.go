package scheduler

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Afterlife8191/veil-public/detect"
	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/policy"
	"github.com/Afterlife8191/veil-public/internal/coordinator/provider"
	"github.com/Afterlife8191/veil-public/internal/coordinator/provider/fake"
	"github.com/Afterlife8191/veil-public/internal/coordinator/store"
)

// awsCanary is a high-confidence credential the pre-persistence gate must never
// let reach storage. It is the same fixture the policy and service tests use.
const awsCanary = "AKIAIOSFODNN7EXAMPLE"

type harness struct {
	t        *testing.T
	s        *Scheduler
	store    *store.Store
	dbPath   string
	adapter  *fake.Adapter
	ch       model.Channel
	builder  model.Binding
	reviewer model.Binding

	// notified records channel wake-ups. It is mutex-guarded because Notify is
	// called from runner goroutines as well as from the test's own RunOnce
	// calls — an unguarded slice here is a race in the harness that -race
	// reports against the scheduler, which is exactly as confusing as it
	// sounds.
	mu       sync.Mutex
	notified []model.ID
}

func (h *harness) notify(id model.ID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.notified = append(h.notified, id)
}

// notifiedCount reports how many channel wake-ups were published.
func (h *harness) notifiedCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.notified)
}

func newHarness(t *testing.T, opts ...func(*Options)) *harness {
	t.Helper()
	ctx := context.Background()

	dbPath := filepath.Join(t.TempDir(), "veil.db")
	st, err := store.OpenWith(ctx, store.Options{Path: dbPath})
	if err != nil {
		t.Fatalf("OpenWith: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	ch, _, err := st.CreateChannel(ctx, store.CreateChannelRequest{
		Name: "project-a", Root: "/p/project-a", DispatchMode: model.DispatchAuto,
	})
	if err != nil {
		t.Fatalf("CreateChannel: %v", err)
	}

	h := &harness{t: t, store: st, dbPath: dbPath, ch: ch, adapter: fake.New()}
	mk := func(role model.Name) model.Binding {
		b, _, err := st.CreateBinding(ctx, store.CreateBindingRequest{
			ChannelID: ch.ID, Role: role, Provider: model.ProviderClaude,
			Executable: "/usr/bin/claude",
			Config:     store.ConfigRevisionFields{Profile: model.ProfileWorkspace},
		})
		if err != nil {
			t.Fatalf("CreateBinding %s: %v", role, err)
		}
		return b
	}
	h.builder, h.reviewer = mk("builder"), mk("reviewer")

	options := Options{
		Store:        st,
		Adapters:     provider.Registry{model.ProviderClaude: h.adapter},
		Gate:         policy.NewGate(detect.BuiltinRules()),
		PollInterval: 20 * time.Millisecond,
		Notify:       h.notify,
	}
	for _, o := range opts {
		o(&options)
	}
	sched, err := New(options)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	h.s = sched
	return h
}

// say appends an owner message with already-resolved mentions.
//
// The scheduler's tests are about what happens after a job exists, so mentions
// are resolved the way the store's own tests resolve them rather than through
// the service. What an *agent* result does with policy is exercised by running
// a turn, which is the path under test.
func (h *harness) say(body string, mentions ...store.MentionRequest) store.AppendMessageResult {
	h.t.Helper()
	res, _, err := h.store.AppendMessage(context.Background(), store.AppendMessageRequest{
		ChannelID: h.ch.ID, AuthorType: model.AuthorHuman, Body: body, Mentions: mentions,
	})
	if err != nil {
		h.t.Fatalf("AppendMessage: %v", err)
	}
	return res
}

func mention(b model.Binding, task string) store.MentionRequest {
	return store.MentionRequest{
		TargetRole: b.Role, Task: task,
		RequestedPriority: model.PriorityNormal, EffectivePriority: model.PriorityNormal,
		Resolution: model.ResolutionResolved, BindingID: b.ID, JobState: model.JobQueued,
	}
}

// run drives one turn and requires that one happened.
func (h *harness) run(b model.Binding) Step {
	h.t.Helper()
	step, err := h.s.RunOnce(context.Background(), b.ID)
	if err != nil {
		h.t.Fatalf("RunOnce: %v", err)
	}
	if !step.Ran {
		h.t.Fatalf("nothing ran for %s (deferred: %q)", b.Role, step.Claim.Deferred)
	}
	return step
}

// idle requires that nothing was runnable.
func (h *harness) idle(b model.Binding) Step {
	h.t.Helper()
	step, err := h.s.RunOnce(context.Background(), b.ID)
	if err != nil {
		h.t.Fatalf("RunOnce: %v", err)
	}
	if step.Ran {
		h.t.Fatalf("a job ran for %s when none should have", b.Role)
	}
	return step
}

func (h *harness) job(id model.ID) model.Job {
	h.t.Helper()
	j, err := h.store.Job(context.Background(), id)
	if err != nil {
		h.t.Fatalf("Job: %v", err)
	}
	return j
}

func (h *harness) history() []model.Message {
	h.t.Helper()
	msgs, err := h.store.History(context.Background(), h.ch.ID, 0, 200)
	if err != nil {
		h.t.Fatalf("History: %v", err)
	}
	return msgs
}

func (h *harness) allow(from, to model.Name) {
	h.t.Helper()
	if _, _, err := h.store.AllowHandoff(context.Background(), h.ch.ID, from, to, ""); err != nil {
		h.t.Fatalf("AllowHandoff: %v", err)
	}
}

// --- The basic lifecycle -----------------------------------------------

// Acceptance scenario 1, the half the scheduler owns: a mention creates work and the
// binding it targets runs it.
func TestQueuedMentionRunsAndPostsItsResult(t *testing.T) {
	h := newHarness(t)
	h.adapter.Script(h.builder.ID, fake.Turn{Message: "implementation complete"})

	said := h.say("@builder build it", mention(h.builder, "build it"))
	step := h.run(h.builder)

	if step.Outcome != model.JobCompleted {
		t.Fatalf("outcome = %s, want completed", step.Outcome)
	}
	if got := h.job(said.Jobs[0].ID); got.State != model.JobCompleted {
		t.Fatalf("job state = %s", got.State)
	}

	msgs := h.history()
	last := msgs[len(msgs)-1]
	if last.AuthorType != model.AuthorAgent {
		t.Fatalf("result author = %s, want agent", last.AuthorType)
	}
	if last.AuthorID != h.builder.ID {
		t.Fatalf("result author id = %s, want the builder binding", last.AuthorID)
	}
	if last.Body != "implementation complete" {
		t.Fatalf("result body = %q", last.Body)
	}
	// The reply threads under the message that asked for it.
	if last.ParentMessageID != said.Message.ID {
		t.Fatalf("parent = %s, want %s", last.ParentMessageID, said.Message.ID)
	}
	// the design: an agent's message inherits the triggering job's chain.
	if last.ChainID != said.Message.ChainID {
		t.Fatalf("chain = %s, want the triggering chain %s", last.ChainID, said.Message.ChainID)
	}

	attempts, err := h.store.Attempts(context.Background(), said.Jobs[0].ID)
	if err != nil {
		t.Fatalf("Attempts: %v", err)
	}
	if len(attempts) != 1 || attempts[0].State != model.AttemptCompleted {
		t.Fatalf("attempts = %+v", attempts)
	}
	if attempts[0].ProviderSessionID == "" {
		t.Fatal("a successful turn must leave its provider session behind")
	}
	binding, err := h.store.Binding(context.Background(), h.builder.ID)
	if err != nil {
		t.Fatalf("Binding: %v", err)
	}
	if binding.ProviderSessionID != attempts[0].ProviderSessionID {
		t.Fatalf("binding session %q does not match the attempt's %q",
			binding.ProviderSessionID, attempts[0].ProviderSessionID)
	}

	// the design requires a committed event to be published. A watcher that is never
	// woken sees the result only when its poll fallback fires, which is the
	// difference between a live channel and one that updates every thirty
	// seconds.
	if h.notifiedCount() == 0 {
		t.Fatal("the channel's watchers were never notified of the result")
	}
}

// Acceptance scenario 2: an agent's message and the downstream job it
// authorized appear atomically.
func TestAuthorizedAgentMentionCreatesDownstreamWork(t *testing.T) {
	h := newHarness(t)
	h.allow("builder", "reviewer")
	h.adapter.Script(h.builder.ID, fake.Turn{
		Message:  "done, please review",
		Mentions: []provider.Mention{{Role: "reviewer", Task: "review the change"}},
	})

	h.say("@builder build it", mention(h.builder, "build it"))
	h.run(h.builder)

	jobs, err := h.store.ListJobs(context.Background(), h.ch.ID, model.JobQueued)
	if err != nil {
		t.Fatalf("ListJobs: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("queued jobs = %d, want the reviewer's", len(jobs))
	}
	downstream := jobs[0]
	if downstream.BindingID != h.reviewer.ID {
		t.Fatalf("downstream job targets %s", downstream.BindingID)
	}
	// the design: a downstream job inherits the chain and takes one more hop.
	if downstream.HandoffDepth != 1 {
		t.Fatalf("handoff depth = %d, want 1", downstream.HandoffDepth)
	}

	// And it runs.
	h.adapter.Script(h.reviewer.ID, fake.Turn{Message: "reviewed, looks good"})
	step := h.run(h.reviewer)
	if step.Outcome != model.JobCompleted {
		t.Fatalf("downstream outcome = %s", step.Outcome)
	}
}

// the design: the default is deny. An agent handoff with no matching rule is
// quarantined(policy) with its reason, and stays owner-recoverable.
func TestForbiddenHandoffIsQuarantinedNotDispatched(t *testing.T) {
	h := newHarness(t)
	h.adapter.Script(h.builder.ID, fake.Turn{
		Message:  "done, please review",
		Mentions: []provider.Mention{{Role: "reviewer", Task: "review it"}},
	})

	h.say("@builder build it", mention(h.builder, "build it"))
	h.run(h.builder)

	jobs, err := h.store.ListJobs(context.Background(), h.ch.ID, model.JobQuarantined)
	if err != nil {
		t.Fatalf("ListJobs: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("quarantined jobs = %d, want 1", len(jobs))
	}
	if jobs[0].QuarantineCause != model.QuarantinePolicy {
		t.Fatalf("cause = %q, want policy", jobs[0].QuarantineCause)
	}
	// The reviewer has nothing to run.
	h.idle(h.reviewer)

	// the design: an owner may release a policy quarantine with an audited reason.
	if _, _, err := h.store.OverrideJob(context.Background(), jobs[0].ID, "reviewed by hand", ""); err != nil {
		t.Fatalf("OverrideJob: %v", err)
	}
	h.adapter.Script(h.reviewer.ID, fake.Turn{Message: "reviewed"})
	if step := h.run(h.reviewer); step.Outcome != model.JobCompleted {
		t.Fatalf("released job outcome = %s", step.Outcome)
	}
}

// the design: an agent's request for urgent is retained and clamped. Only owner
// messages may create effective urgent work.
func TestAgentUrgentRequestIsDowngraded(t *testing.T) {
	h := newHarness(t)
	h.allow("builder", "reviewer")
	h.adapter.Script(h.builder.ID, fake.Turn{
		Message: "urgent handoff",
		Mentions: []provider.Mention{
			{Role: "reviewer", Task: "drop everything", Priority: model.PriorityUrgent},
		},
	})

	h.say("@builder build it", mention(h.builder, "build it"))
	h.run(h.builder)

	msgs := h.history()
	mentions, err := h.store.Mentions(context.Background(), msgs[len(msgs)-1].ID)
	if err != nil {
		t.Fatalf("Mentions: %v", err)
	}
	if len(mentions) != 1 {
		t.Fatalf("mentions = %d", len(mentions))
	}
	m := mentions[0]
	if m.RequestedPriority != model.PriorityUrgent {
		t.Fatalf("requested priority = %q; the request must be retained", m.RequestedPriority)
	}
	if m.EffectivePriority != model.PriorityNormal {
		t.Fatalf("effective priority = %q, want normal", m.EffectivePriority)
	}
	if !m.Downgraded() {
		t.Fatal("the downgrade must be visible")
	}
}

// Acceptance scenario 17: a malformed result stays visible and creates no
// guessed handoff.
func TestMalformedResultCreatesNoHandoff(t *testing.T) {
	h := newHarness(t)
	h.allow("builder", "reviewer")
	h.adapter.Script(h.builder.ID, fake.Turn{
		RawOutput: "I finished the work and @reviewer should look at it.",
	})

	h.say("@builder build it", mention(h.builder, "build it"))
	step := h.run(h.builder)

	if step.Outcome != model.JobCompletedWithWarn {
		t.Fatalf("outcome = %s, want completed_with_warning", step.Outcome)
	}
	msgs := h.history()
	last := msgs[len(msgs)-1]
	if !strings.Contains(last.Body, "I finished the work") {
		t.Fatalf("the useful text must be stored, got %q", last.Body)
	}
	jobs, err := h.store.ListJobs(context.Background(), h.ch.ID, model.JobQueued)
	if err != nil {
		t.Fatalf("ListJobs: %v", err)
	}
	if len(jobs) != 0 {
		t.Fatalf("malformed output produced %d queued jobs; it must produce none", len(jobs))
	}
	h.idle(h.reviewer)
}

// Acceptance scenario 13, the agent-output half: a high-confidence secret in a
// result creates only a visible withheld tombstone, and the raw value reaches
// no storage or output surface.
func TestSecretInAgentOutputIsWithheld(t *testing.T) {
	h := newHarness(t)
	h.allow("builder", "reviewer")
	h.adapter.Script(h.builder.ID, fake.Turn{
		Message: "here is the key " + awsCanary,
		Mentions: []provider.Mention{
			{Role: "reviewer", Task: "check " + awsCanary},
		},
	})

	h.say("@builder build it", mention(h.builder, "build it"))
	step := h.run(h.builder)

	if step.Outcome != model.JobCompletedWithWarn {
		t.Fatalf("outcome = %s, want completed_with_warning", step.Outcome)
	}
	msgs := h.history()
	last := msgs[len(msgs)-1]
	if last.Kind != model.MessageWithheld {
		t.Fatalf("result kind = %s, want withheld", last.Kind)
	}
	if last.Body != "" {
		t.Fatalf("a withheld tombstone must carry no body, got %q", last.Body)
	}
	if last.AuthorType != model.AuthorSystem {
		t.Fatalf("author = %s; the tombstone is Veil's, not the agent's", last.AuthorType)
	}
	if !last.WithheldFindingID.Valid() {
		t.Fatal("the tombstone must reference its redacted finding")
	}
	// A mention parsed out of content Veil discarded is not evidence of
	// anything, so no downstream work exists.
	jobs, err := h.store.ListJobs(context.Background(), h.ch.ID, "")
	if err != nil {
		t.Fatalf("ListJobs: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("jobs = %d; a withheld result must create none", len(jobs))
	}

	assertCanaryAbsent(t, h)
}

// assertCanaryAbsent proves the raw match reached no storage surface.
//
// The database and its write-ahead log are checked as raw bytes rather than
// through a query: the design's guarantee is about what exists on disk, and a
// SELECT would only prove that the rows this test knows to look at are clean.
func assertCanaryAbsent(t *testing.T, h *harness) {
	t.Helper()
	if err := h.store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for _, suffix := range []string{"", "-wal", "-shm"} {
		path := h.dbPath + suffix
		data, err := os.ReadFile(path)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		if strings.Contains(string(data), awsCanary) {
			t.Fatalf("the raw credential survives in %s", filepath.Base(path))
		}
	}
}

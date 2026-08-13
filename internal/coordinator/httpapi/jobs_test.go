package httpapi

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/store"
)

// jobSeed names the state a pair of seeded jobs must be in.
type jobSeed string

const (
	seedAwaiting    jobSeed = "awaiting_approval"
	seedQueued      jobSeed = "queued"
	seedRetryable   jobSeed = "retryable"
	seedQuarantined jobSeed = "quarantined_policy"
)

// seedJobPair returns two distinct jobs in the requested state.
//
// It writes through the store rather than the API, and that is not a shortcut
// around the transport under test. Three of these states cannot be reached
// through the API at all without executing a turn: an owner mention always
// queues, so `awaiting_approval` needs an agent-originated mention, and
// a retryable job needs a turn that already ended. The transport is still
// exercised by the routes themselves; only their preconditions are arranged
// here.
//
// The pair is memoised per fixture. The conformance walk calls an exerciser
// several times against one fixture and requires the same request each time, so
// a seed that minted new jobs per call would turn every replay into a reuse and
// fail for reasons entirely its own.
func (f *fixture) seedJobPair(kind jobSeed) (string, string) {
	f.t.Helper()
	if f.jobSeeds == nil {
		f.jobSeeds = map[jobSeed][2]string{}
	}
	if ids, ok := f.jobSeeds[kind]; ok {
		return ids[0], ids[1]
	}
	f.seedAgent()

	ctx := context.Background()
	ch, err := f.store.ChannelByName(ctx, "probe")
	if err != nil {
		f.t.Fatalf("seed jobs: %v", err)
	}
	bindings, err := f.store.ListBindings(ctx, ch.ID)
	if err != nil {
		f.t.Fatalf("seed jobs: %v", err)
	}
	var builder model.Binding
	for _, b := range bindings {
		if b.Role == "builder" {
			builder = b
		}
	}
	if builder.ID == "" {
		f.t.Fatal("seed jobs: no builder binding")
	}

	req := store.MentionRequest{
		TargetRole: builder.Role, Task: "conformance work",
		RequestedPriority: model.PriorityNormal, EffectivePriority: model.PriorityNormal,
		Resolution: model.ResolutionResolved, BindingID: builder.ID,
		JobState: model.JobQueued,
	}
	switch kind {
	case seedAwaiting:
		req.JobState = model.JobAwaitingApproval
	case seedQuarantined:
		req.Resolution = model.ResolutionQuarantinedPolicy
		req.JobState = model.JobQuarantined
		req.QuarantineCause = model.QuarantinePolicy
	}

	var ids [2]string
	for i := range ids {
		out, _, err := f.store.AppendMessage(ctx, store.AppendMessageRequest{
			ChannelID:  ch.ID,
			AuthorType: model.AuthorHuman,
			Body:       "conformance seed",
			Mentions:   []store.MentionRequest{req},
		})
		if err != nil {
			f.t.Fatalf("seed jobs: %v", err)
		}
		job := out.Jobs[0]
		if kind == seedRetryable {
			// Cancelling a queued job is immediate and leaves it retryable,
			// which is the cheapest honest way to reach that state without a
			// provider turn.
			if _, _, err := f.store.CancelJob(ctx, job.ID, ""); err != nil {
				f.t.Fatalf("seed jobs: %v", err)
			}
		}
		ids[i] = job.ID.String()
	}
	f.jobSeeds[kind] = ids
	return ids[0], ids[1]
}

// jobAction builds the exerciser for a durable-replay job route.
//
// The differing request is a *different job* under the same key, which is the
// reuse worth catching: answering it from the first job's record would report
// one job's outcome for another.
func jobAction(action string, kind jobSeed, body func(id string) any) exerciser {
	path := func(id string) string { return "/v1/jobs/" + id + "/" + action }
	return exerciser{
		want: ReplayDurable,
		call: func(f *fixture, key string) (*http.Response, []byte) {
			first, _ := f.seedJobPair(kind)
			return f.ownerCall(http.MethodPost, path(first), body(first), key)
		},
		callVariant: func(f *fixture, key string) (*http.Response, []byte) {
			_, second := f.seedJobPair(kind)
			return f.ownerCall(http.MethodPost, path(second), body(second), key)
		},
		callRaw: func(f *fixture, keys []string) (*http.Response, []byte) {
			// The multiplicity check is refused by the middleware before any
			// handler runs, so the job need not exist for it to prove anything.
			return f.rawKeyCall(http.MethodPost, path(model.NewID().String()), body(""), keys)
		},
	}
}

func noBody(string) any { return nil }

func overrideBody(string) any { return OverrideBody{Reason: "reviewed by hand"} }

// --- Behaviour beyond the conformance walk -------------------------------

// Acceptance scenario 24 at the API level, which is the debt the domain layer handed forward:
// an owner may move quarantined(policy) to queued only with a non-empty audited
// reason, and the same operation must refuse quarantined(limit).
func TestOverrideRequiresAReasonAndRefusesALimitQuarantine(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, Options{})
	policyJob, _ := f.seedJobPair(seedQuarantined)

	t.Run("an empty reason is refused", func(t *testing.T) {
		resp, body := f.ownerCall(http.MethodPost, "/v1/jobs/"+policyJob+"/override",
			OverrideBody{Reason: "   "}, "override-empty")
		if resp.StatusCode == http.StatusOK {
			t.Fatalf("an override with no reason succeeded: %s", body)
		}
	})

	t.Run("an audited reason releases the job", func(t *testing.T) {
		resp, body := f.ownerCall(http.MethodPost, "/v1/jobs/"+policyJob+"/override",
			OverrideBody{Reason: "checked the payload by hand"}, "override-ok")
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status = %d (%s)", resp.StatusCode, body)
		}
		var view JobActionView
		f.decodeData(body, &view)
		if view.Job.State != string(model.JobQueued) {
			t.Fatalf("state = %q, want queued", view.Job.State)
		}
		if view.Job.QuarantineCause != "" {
			t.Fatalf("the released job still carries cause %q", view.Job.QuarantineCause)
		}

		// The reason is auditable, and the audit is what makes the release
		// accountable rather than merely possible.
		id, err := model.ParseID(policyJob)
		if err != nil {
			t.Fatal(err)
		}
		events, err := f.store.JobEvents(ctx, id)
		if err != nil {
			t.Fatalf("JobEvents: %v", err)
		}
		var found bool
		for _, e := range events {
			if e.Kind == model.JobEventOverride && e.Reason == "checked the payload by hand" {
				found = true
			}
		}
		if !found {
			t.Fatalf("no override event carries the reason: %+v", events)
		}
	})

	t.Run("a limit quarantine is terminal", func(t *testing.T) {
		limitJob := f.seedLimitQuarantinedJob()
		resp, body := f.ownerCall(http.MethodPost, "/v1/jobs/"+limitJob+"/override",
			OverrideBody{Reason: "let it through anyway"}, "override-limit")
		if resp.StatusCode == http.StatusOK {
			t.Fatalf("override released a limit quarantine: %s", body)
		}
		if !strings.Contains(string(body), "terminal") {
			t.Fatalf("the refusal should say why: %s", body)
		}
	})
}

// seedLimitQuarantinedJob creates a job the chain budget refused.
func (f *fixture) seedLimitQuarantinedJob() string {
	f.t.Helper()
	ctx := context.Background()
	f.seedAgent()
	ch, err := f.store.ChannelByName(ctx, "probe")
	if err != nil {
		f.t.Fatal(err)
	}
	bindings, err := f.store.ListBindings(ctx, ch.ID)
	if err != nil {
		f.t.Fatal(err)
	}
	var builder model.Binding
	for _, b := range bindings {
		if b.Role == "builder" {
			builder = b
		}
	}
	out, _, err := f.store.AppendMessage(ctx, store.AppendMessageRequest{
		ChannelID: ch.ID, AuthorType: model.AuthorHuman, Body: "over the limit",
		Mentions: []store.MentionRequest{{
			TargetRole: builder.Role, Task: "too deep",
			RequestedPriority: model.PriorityNormal, EffectivePriority: model.PriorityNormal,
			Resolution: model.ResolutionQuarantinedLimit, BindingID: builder.ID,
			JobState: model.JobQuarantined, QuarantineCause: model.QuarantineLimit,
		}},
	})
	if err != nil {
		f.t.Fatal(err)
	}
	return out.Jobs[0].ID.String()
}

// Approval and rejection are the two halves of acceptance scenario 3 that the
// API owns: only an owner may take either, and rejection is terminal.
func TestApproveAndRejectAtTheAPI(t *testing.T) {
	f := newFixture(t, Options{})
	approve, reject := f.seedJobPair(seedAwaiting)

	resp, body := f.ownerCall(http.MethodPost, "/v1/jobs/"+approve+"/approve", nil, "approve-1")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("approve: %d (%s)", resp.StatusCode, body)
	}
	var view JobActionView
	f.decodeData(body, &view)
	if view.Job.State != string(model.JobQueued) {
		t.Fatalf("approved job = %q, want queued", view.Job.State)
	}

	resp, body = f.ownerCall(http.MethodPost, "/v1/jobs/"+reject+"/reject", nil, "reject-1")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("reject: %d (%s)", resp.StatusCode, body)
	}
	f.decodeData(body, &view)
	if view.Job.State != string(model.JobRejected) {
		t.Fatalf("rejected job = %q", view.Job.State)
	}

	// Rejection is terminal: nothing moves it on.
	resp, body = f.ownerCall(http.MethodPost, "/v1/jobs/"+reject+"/approve", nil, "approve-rejected")
	if resp.StatusCode == http.StatusOK {
		t.Fatalf("a rejected job was approved: %s", body)
	}
}

// A job with no turn in flight is cancelled outright; the API says so rather
// than reporting an interruption that did not happen.
func TestCancelQueuedJob(t *testing.T) {
	f := newFixture(t, Options{})
	job, _ := f.seedJobPair(seedQueued)

	resp, body := f.ownerCall(http.MethodPost, "/v1/jobs/"+job+"/cancel", nil, "cancel-1")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("cancel: %d (%s)", resp.StatusCode, body)
	}
	var view JobActionView
	f.decodeData(body, &view)
	if view.Job.State != string(model.JobCancelled) {
		t.Fatalf("state = %q, want cancelled", view.Job.State)
	}
	if view.Interrupted {
		t.Fatal("a queued job has no turn to interrupt")
	}
}

func TestGetJob(t *testing.T) {
	f := newFixture(t, Options{})
	job, _ := f.seedJobPair(seedQueued)

	resp, body := f.ownerCall(http.MethodGet, "/v1/jobs/"+job, nil, "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d (%s)", resp.StatusCode, body)
	}
	var view JobView
	f.decodeData(body, &view)
	if view.ID != job {
		t.Fatalf("id = %q, want %q", view.ID, job)
	}

	// A malformed identifier is a client mistake, not a missing job.
	resp, _ = f.ownerCall(http.MethodGet, "/v1/jobs/not-a-uuid", nil, "")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status for a malformed id = %d, want 400", resp.StatusCode)
	}
}

// Acceptance scenario 25 at the API level, the other half of the debt the domain layer handed
// forward: a configuration change reaches every not-yet-started job, and each
// one's audit references the revision that changed under it.
//
// The running-attempt half — an attempt finishing on its recorded revision,
// then the worker restarting — needs a provider turn and lives in the
// scheduler's TestConfigRevisionActivatesAfterTheRunningAttempt. What the API
// owns is that the change is reported and audited, which is what an operator
// sees.
func TestConfigChangeAuditsEveryQueuedJob(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, Options{})
	first, second := f.seedJobPair(seedQueued)

	resp, body := f.ownerCall(http.MethodPost, "/v1/channels/probe/agents/builder/config",
		SetAgentConfigBody{Model: strptr("opus")}, "config-1")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d (%s)", resp.StatusCode, body)
	}
	var view ConfigRevisionResultView
	f.decodeData(body, &view)

	// With no attempt running the revision activates immediately.
	if !view.Activated {
		t.Fatal("no attempt is running, so the revision should have activated")
	}
	if view.Revision.Model != "opus" {
		t.Fatalf("revision model = %q", view.Revision.Model)
	}

	affected := map[string]bool{}
	for _, id := range view.AffectedJobs {
		affected[id] = true
	}
	for _, id := range []string{first, second} {
		if !affected[id] {
			t.Fatalf("queued job %s was not reported as affected: %v", id, view.AffectedJobs)
		}
		jobID, err := model.ParseID(id)
		if err != nil {
			t.Fatal(err)
		}
		events, err := f.store.JobEvents(ctx, jobID)
		if err != nil {
			t.Fatalf("JobEvents: %v", err)
		}
		var linked bool
		for _, e := range events {
			if e.Kind == model.JobEventConfigRevision {
				linked = true
			}
		}
		if !linked {
			t.Fatalf("job %s has no config_revision audit event: %+v", id, events)
		}
	}

	// A job that already finished is not "not yet started", so it must not be
	// reported: telling an operator that a completed job will run under a new
	// revision would be false.
	cancelled, _ := f.seedJobPair(seedRetryable)
	resp, body = f.ownerCall(http.MethodPost, "/v1/channels/probe/agents/builder/config",
		SetAgentConfigBody{Model: strptr("sonnet")}, "config-2")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d (%s)", resp.StatusCode, body)
	}
	f.decodeData(body, &view)
	for _, id := range view.AffectedJobs {
		if id == cancelled {
			t.Fatal("a cancelled job was reported as affected by a configuration change")
		}
	}
}

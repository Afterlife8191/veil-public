package fake

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/provider"
)

// The fake must satisfy the contract it stands in for; a drift here would let
// the offline suite pass against a shape no real adapter has.
var _ provider.Adapter = (*Adapter)(nil)

type harness struct {
	adapter *Adapter
	worker  provider.Worker
	binding model.ID
	events  *recordingSink
}

type recordingSink struct {
	mu     sync.Mutex
	events []provider.Event
	err    error
}

func (s *recordingSink) Emit(_ context.Context, e provider.Event) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	s.events = append(s.events, e)
	return nil
}

func (s *recordingSink) seen() []provider.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]provider.Event(nil), s.events...)
}

func newHarness(t *testing.T, opts ...Option) *harness {
	t.Helper()
	a := New(opts...)
	binding := model.NewID()
	sink := &recordingSink{}
	w, err := a.StartWorker(context.Background(), provider.WorkerRequest{
		BindingID: binding,
		ChannelID: model.NewID(),
		Role:      "builder",
		Provider:  model.ProviderClaude,
		WorkDir:   "/projects/project-a",
		Config: provider.Config{
			Revision: 3,
			Model:    "opus",
			Effort:   "high",
			Profile:  model.ProfileWorkspace,
		},
	}, sink)
	if err != nil {
		t.Fatalf("StartWorker: %v", err)
	}
	return &harness{adapter: a, worker: w, binding: binding, events: sink}
}

func (h *harness) send(t *testing.T) provider.TurnResult {
	t.Helper()
	res, err := h.adapter.SendTurn(context.Background(), h.worker, turnRequest())
	if err != nil {
		t.Fatalf("SendTurn: %v", err)
	}
	if err := res.Validate(); err != nil {
		t.Fatalf("the fake produced a result the contract rejects: %v", err)
	}
	return res
}

func turnRequest() provider.TurnRequest {
	return provider.TurnRequest{
		JobID:        model.NewID(),
		AttemptID:    model.NewID(),
		ChainID:      model.NewID(),
		DeliveryID:   model.NewID(),
		OutputSchema: provider.FinalOutputSchema,
		Envelope: provider.Envelope{
			ChannelName: "project-a",
			Role:        "builder",
			Task:        "do the thing",
			Trigger:     provider.EnvelopeMessage{Seq: 1, Author: "owner", Body: "do the thing"},
		},
	}
}

func TestDefaultTurnSucceeds(t *testing.T) {
	h := newHarness(t)
	res := h.send(t)

	if res.Outcome != provider.OutcomeSuccess {
		t.Fatalf("outcome = %s", res.Outcome)
	}
	if res.Final == nil {
		t.Fatal("the zero Turn must produce a schema-valid result")
	}
	if res.MalformedReason != "" {
		t.Fatalf("unexpected malformed reason %q", res.MalformedReason)
	}
	if res.Text != res.Final.Message {
		t.Fatalf("text %q should be the final message %q", res.Text, res.Final.Message)
	}
}

func TestScriptedMentionsReachTheResult(t *testing.T) {
	h := newHarness(t)
	h.adapter.Script(h.binding, Turn{
		Message: "implementation complete",
		Mentions: []provider.Mention{
			{Role: "reviewer", Task: "review it", Priority: model.PriorityNormal},
		},
	})
	res := h.send(t)
	if res.Final == nil || len(res.Final.Mentions) != 1 {
		t.Fatalf("result = %+v", res.Final)
	}
	if res.Final.Mentions[0].Role != "reviewer" {
		t.Fatalf("mention role = %q", res.Final.Mentions[0].Role)
	}
}

// the design: useful text that violates the schema is stored and creates no
// downstream job. The fake reaches that state through the shipped parser, not
// through a short-circuit.
func TestMalformedOutputIsInterpretedByTheRealParser(t *testing.T) {
	cases := []struct {
		name string
		turn Turn
		text string
	}{
		{
			name: "prose instead of a result",
			turn: Turn{RawOutput: "I did the work but forgot the schema."},
			text: "I did the work but forgot the schema.",
		},
		{
			name: "duplicate mention roles",
			turn: Turn{RawOutput: `{"message":"done","mentions":[{"role":"a","task":"x"},{"role":"a","task":"y"}]}`},
			text: `{"message":"done","mentions":[{"role":"a","task":"x"},{"role":"a","task":"y"}]}`,
		},
		{
			name: "no output at all",
			turn: Turn{UseRawOutput: true},
			text: "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.adapter.Script(h.binding, tc.turn)
			res := h.send(t)

			if res.Outcome != provider.OutcomeSuccess {
				t.Fatalf("a malformed result is still a finished turn, got outcome %s", res.Outcome)
			}
			if res.Final != nil {
				t.Fatalf("malformed output must never be routable, got %+v", res.Final)
			}
			if res.MalformedReason == "" {
				t.Fatal("a malformed result must say why")
			}
			if res.Text != tc.text {
				t.Fatalf("text = %q, want %q", res.Text, tc.text)
			}
		})
	}
}

func TestNonSuccessOutcomes(t *testing.T) {
	cases := []struct {
		name    string
		turn    Turn
		outcome provider.Outcome
	}{
		{"blocked tool", Turn{Outcome: provider.OutcomeBlocked}, provider.OutcomeBlocked},
		{"failure", Turn{Outcome: provider.OutcomeFailed}, provider.OutcomeFailed},
		{
			"quota exhaustion is not transient",
			Turn{Outcome: provider.OutcomeFailed, Failure: &provider.Failure{
				Class: provider.FailureQuota, Code: "quota", Message: "monthly allowance exhausted",
			}},
			provider.OutcomeFailed,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.adapter.Script(h.binding, tc.turn)
			res := h.send(t)

			if res.Outcome != tc.outcome {
				t.Fatalf("outcome = %s, want %s", res.Outcome, tc.outcome)
			}
			if res.Failure == nil {
				t.Fatal("a non-success outcome must describe its failure")
			}
			if res.Final != nil {
				t.Fatal("a non-success turn must not carry a routable result")
			}
		})
	}
}

// A quota failure must never read as retryable: the design waits for owner retry
// after the provider reset and never purchases extra usage.
func TestQuotaFailureIsNotAutomaticallyRetryable(t *testing.T) {
	h := newHarness(t)
	h.adapter.Script(h.binding, Turn{
		Outcome: provider.OutcomeFailed,
		Failure: &provider.Failure{Class: provider.FailureQuota, Code: "quota"},
	})
	if h.send(t).Failure.Retryable() {
		t.Fatal("quota exhaustion must not be auto-retried")
	}
}

func TestSessionContinuity(t *testing.T) {
	h := newHarness(t)
	first := h.send(t)
	if first.ProviderSessionID == "" {
		t.Fatal("a first turn must establish and report a session")
	}
	if _, err := model.ParseProviderSessionID(first.ProviderSessionID.String()); err != nil {
		t.Fatalf("the minted session must be storable: %v", err)
	}

	second := h.send(t)
	if second.ProviderSessionID != first.ProviderSessionID {
		t.Fatalf("second turn reported session %q, want %q resumed",
			second.ProviderSessionID, first.ProviderSessionID)
	}

	calls := h.adapter.Calls()
	if len(calls) != 2 {
		t.Fatalf("recorded %d calls", len(calls))
	}
	if calls[0].ResumedSession != "" {
		t.Fatalf("the first turn resumed %q; it should have started a new conversation",
			calls[0].ResumedSession)
	}
	if calls[1].ResumedSession != first.ProviderSessionID {
		t.Fatalf("the second turn resumed %q, want %q", calls[1].ResumedSession, first.ProviderSessionID)
	}
}

// A scripted reset opens a new conversation. This is the case
// store.requireSessionContinuity turns on: an attempt that starts a new session
// must report it, and the binding's previous session is stale rather than
// satisfying.
func TestNewSessionReplacesTheResumedOne(t *testing.T) {
	h := newHarness(t)
	first := h.send(t)
	h.adapter.Script(h.binding, Turn{NewSession: true})
	second := h.send(t)

	if second.ProviderSessionID == first.ProviderSessionID {
		t.Fatal("NewSession must not resume the previous conversation")
	}
	if h.worker.SessionID() != second.ProviderSessionID {
		t.Fatalf("worker holds %q, want %q", h.worker.SessionID(), second.ProviderSessionID)
	}
}

// the design: cancellation retains the provider session unless the provider reports
// it invalid. Dropping it would silently start the next turn in a new
// conversation.
func TestCancelRetainsTheSession(t *testing.T) {
	h := newHarness(t)
	established := h.send(t)

	block := make(chan struct{})
	h.adapter.Script(h.binding, Turn{Block: block})

	done := make(chan provider.TurnResult, 1)
	go func() {
		res, err := h.adapter.SendTurn(context.Background(), h.worker, turnRequest())
		if err != nil {
			t.Errorf("SendTurn: %v", err)
		}
		done <- res
	}()

	// The turn is in flight exactly because it is blocked; no sleep required.
	waitRunning(t, h)
	if err := h.adapter.CancelTurn(context.Background(), h.worker); err != nil {
		t.Fatalf("CancelTurn: %v", err)
	}

	res := <-done
	if res.Outcome != provider.OutcomeCancelled {
		t.Fatalf("outcome = %s, want cancelled", res.Outcome)
	}
	if res.ProviderSessionID != established.ProviderSessionID {
		t.Fatalf("cancel dropped the session: %q, want %q",
			res.ProviderSessionID, established.ProviderSessionID)
	}
	close(block)

	calls := h.adapter.Calls()
	if !calls[len(calls)-1].Cancelled {
		t.Fatal("the cancelled turn was not recorded as cancelled")
	}
}

// Cancelling a worker with no turn in flight is not an error: the design makes
// cancelling queued work immediate and store-side, so a cancel racing a turn
// that already finished is the normal case.
func TestCancelWithNoTurnInFlightSucceeds(t *testing.T) {
	h := newHarness(t)
	if err := h.adapter.CancelTurn(context.Background(), h.worker); err != nil {
		t.Fatalf("CancelTurn on an idle worker: %v", err)
	}
	if res := h.send(t); res.Outcome != provider.OutcomeSuccess {
		t.Fatalf("an idle cancel poisoned the next turn: %s", res.Outcome)
	}
}

func TestBlockedTurnCompletesWhenReleased(t *testing.T) {
	h := newHarness(t)
	block := make(chan struct{})
	h.adapter.Script(h.binding, Turn{Block: block, Message: "released"})

	done := make(chan provider.TurnResult, 1)
	go func() {
		res, err := h.adapter.SendTurn(context.Background(), h.worker, turnRequest())
		if err != nil {
			t.Errorf("SendTurn: %v", err)
		}
		done <- res
	}()

	waitRunning(t, h)
	close(block)
	res := <-done
	if res.Final == nil || res.Final.Message != "released" {
		t.Fatalf("result = %+v", res.Final)
	}
}

func TestBlockedTurnHonoursContextCancellation(t *testing.T) {
	h := newHarness(t)
	h.adapter.Script(h.binding, Turn{Block: make(chan struct{})})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := h.adapter.SendTurn(ctx, h.worker, turnRequest())
		done <- err
	}()
	waitRunning(t, h)
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
}

// Two turns sharing one provider session would corrupt conversation ordering.
// The store's one-active-job-per-binding index should make this
// unreachable, so the fake fails loudly rather than quietly interleaving.
func TestOneTurnAtATimePerWorker(t *testing.T) {
	h := newHarness(t)
	block := make(chan struct{})
	h.adapter.Script(h.binding, Turn{Block: block})

	started := make(chan struct{})
	go func() {
		close(started)
		if _, err := h.adapter.SendTurn(context.Background(), h.worker, turnRequest()); err != nil {
			t.Errorf("first SendTurn: %v", err)
		}
	}()
	<-started
	waitRunning(t, h)

	_, err := h.adapter.SendTurn(context.Background(), h.worker, turnRequest())
	if err == nil {
		t.Fatal("a second concurrent turn must be refused")
	}
	if !strings.Contains(err.Error(), "already has a turn in flight") {
		t.Fatalf("err = %v", err)
	}
	close(block)
}

func TestEventsReachTheSink(t *testing.T) {
	h := newHarness(t)
	h.adapter.Script(h.binding, Turn{Events: []provider.Event{
		{Kind: model.AttemptEventStart, ProviderEventType: "system.init"},
		{Kind: model.AttemptEventTool, ProviderEventType: "tool.use", PayloadJSON: `{"name":"Read"}`},
	}})
	h.send(t)

	seen := h.events.seen()
	if len(seen) != 2 {
		t.Fatalf("sink saw %d events, want 2", len(seen))
	}
	if seen[0].Kind != model.AttemptEventStart || seen[1].Kind != model.AttemptEventTool {
		t.Fatalf("events = %+v", seen)
	}
}

// the design case 5: a sink refusing an event is backpressure or shutdown, and the
// adapter must stop producing rather than buffer without bound.
func TestSinkErrorStopsTheTurn(t *testing.T) {
	h := newHarness(t)
	sinkErr := errors.New("slow consumer")
	h.events.err = sinkErr
	h.adapter.Script(h.binding, Turn{Events: []provider.Event{{Kind: model.AttemptEventStart}}})

	_, err := h.adapter.SendTurn(context.Background(), h.worker, turnRequest())
	if !errors.Is(err, sinkErr) {
		t.Fatalf("err = %v, want the sink's error", err)
	}
}

func TestScriptIsConsumedFIFOThenFallsBack(t *testing.T) {
	h := newHarness(t, WithFallback(Turn{Message: "fallback"}))
	h.adapter.Script(h.binding, Turn{Message: "first"}, Turn{Message: "second"})

	for _, want := range []string{"first", "second", "fallback", "fallback"} {
		res := h.send(t)
		if res.Final == nil || res.Final.Message != want {
			t.Fatalf("turn produced %+v, want message %q", res.Final, want)
		}
	}
}

// Scripts are per binding: one binding's queue must not answer another's turn.
func TestScriptsAreScopedToTheirBinding(t *testing.T) {
	a := New(WithFallback(Turn{Message: "fallback"}))
	other := model.NewID()
	a.Script(other, Turn{Message: "for the other binding"})

	w, err := a.StartWorker(context.Background(), provider.WorkerRequest{
		BindingID: model.NewID(), Role: "builder",
	}, nil)
	if err != nil {
		t.Fatalf("StartWorker: %v", err)
	}
	res, err := a.SendTurn(context.Background(), w, turnRequest())
	if err != nil {
		t.Fatalf("SendTurn: %v", err)
	}
	if res.Final.Message != "fallback" {
		t.Fatalf("message = %q; another binding's script was consumed", res.Final.Message)
	}
}

func TestWorkerOwnership(t *testing.T) {
	h := newHarness(t)
	if err := h.adapter.StopWorker(context.Background(), h.worker); err != nil {
		t.Fatalf("StopWorker: %v", err)
	}
	if _, err := h.adapter.SendTurn(context.Background(), h.worker, turnRequest()); !errors.Is(err, provider.ErrNoWorker) {
		t.Fatalf("a stopped worker must be refused, got %v", err)
	}
	if err := h.adapter.CancelTurn(context.Background(), h.worker); !errors.Is(err, provider.ErrNoWorker) {
		t.Fatalf("cancelling a stopped worker must be refused, got %v", err)
	}

	foreign := New()
	if _, err := foreign.SendTurn(context.Background(), h.worker, turnRequest()); !errors.Is(err, provider.ErrNoWorker) {
		t.Fatalf("another adapter's worker must be refused, got %v", err)
	}
}

// The configuration an attempt froze must reach the adapter; scenario 29's
// argv-level claim is the real adapters', and this is its equivalent here.
func TestCallRecordsThePinnedConfiguration(t *testing.T) {
	h := newHarness(t)
	h.send(t)
	call := h.adapter.Calls()[0]

	if call.Model != "opus" || call.Effort != "high" {
		t.Fatalf("model %q effort %q did not reach the adapter", call.Model, call.Effort)
	}
	if call.Profile != model.ProfileWorkspace {
		t.Fatalf("profile = %q", call.Profile)
	}
	if call.ConfigRevision != 3 {
		t.Fatalf("config revision = %d", call.ConfigRevision)
	}
	if call.WorkDir != "/projects/project-a" {
		t.Fatalf("work dir = %q", call.WorkDir)
	}
	if !strings.Contains(call.Envelope, "do the thing") {
		t.Fatal("the rendered envelope did not reach the adapter")
	}
}

func TestProbeReportsCapabilitiesWithoutAModelCall(t *testing.T) {
	a := New()
	caps, err := a.Probe(context.Background(), "/usr/bin/claude")
	if err != nil {
		t.Fatalf("Probe: %v", err)
	}
	if caps.Executable != "/usr/bin/claude" {
		t.Fatalf("executable = %q", caps.Executable)
	}
	if reasons := caps.Unavailable(true, true); len(reasons) != 0 {
		t.Fatalf("the default fake should be dispatchable, got %v", reasons)
	}
	// A provider upgrade that removed structured output must make the binding
	// unavailable rather than silently degrade.
	degraded := DefaultCapabilities()
	degraded.StructuredOutput = false
	a.SetCapabilities(degraded)
	caps, _ = a.Probe(context.Background(), "")
	if len(caps.Unavailable(false, false)) == 0 {
		t.Fatal("a provider without structured output must be unavailable")
	}
	if a.Probes() != 2 {
		t.Fatalf("Probes() = %d, want 2", a.Probes())
	}
}

// waitRunning blocks until the worker reports a turn in flight.
//
// It spins on the adapter's own state rather than sleeping: the point of the
// blocking Turn is that "running" is a state the test creates, so waiting for
// it must not reintroduce a timing assumption.
func waitRunning(t *testing.T, h *harness) {
	t.Helper()
	w := h.worker.(*worker)
	for {
		w.mu.Lock()
		running := w.running
		w.mu.Unlock()
		if running {
			return
		}
		runtime.Gosched()
	}
}

// Package fake is the deterministic provider adapter the offline core is
// tested against.
//
// One project rule makes this package load-bearing rather than convenient:
// store, policy, scheduler, API, recovery, and CLI tests use fake adapters and
// sanitized fixtures, and normal tests never invoke a provider, use provider
// credentials, access the network, or consume subscription quota. Everything
// The scheduler proves about the job lifecycle is proven here with it.
//
// Determinism is the design constraint. Nothing in this package sleeps, reads a
// clock to decide behaviour, or races to a timeout: a turn that must be
// observed mid-flight blocks on a channel the test closes, so "while the job is
// running" is a state the test creates rather than one it waits for. A fake
// that needed a sleep to be reliable would push that sleep into every scheduler
// test above it.
package fake

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/provider"
)

// Turn scripts one turn's behaviour.
//
// The zero Turn is a successful, schema-valid, mention-free result, because
// that is the case most tests need and the one they should not have to spell
// out. Every deviation from it is an explicitly set field.
type Turn struct {
	// Message is the final result's message text. Empty uses a stable default
	// so a scripted success is never accidentally malformed.
	Message  string
	Mentions []provider.Mention

	// RawOutput replaces the structured result with literal bytes. This is how
	// a malformed result is scripted: the adapter runs the same
	// provider.InterpretOutput a real one does, so the malformed path under
	// test is the shipped path, not a fake short-circuit.
	RawOutput string
	// UseRawOutput lets RawOutput be the empty string on purpose, scripting a
	// turn that produced no final output at all.
	UseRawOutput bool

	// Outcome defaults to success. Any other value requires Failure.
	Outcome provider.Outcome
	Failure *provider.Failure

	Usage  model.Usage
	Events []provider.Event

	// Block holds the turn until it is closed, the turn is cancelled, or the
	// context ends. It is the deterministic stand-in for a slow provider.
	Block <-chan struct{}

	// NewSession makes this turn establish a fresh provider session instead of
	// resuming the worker's. It is how a session reset and a first-ever turn
	// are told apart in tests, which is precisely the distinction
	// store.requireSessionContinuity turns on.
	NewSession bool
	// SessionID overrides the minted session. Empty mints a deterministic one.
	SessionID model.ProviderSessionID
}

// Call records one delivered turn, for assertions.
//
// It captures what the adapter was actually given rather than what the test
// believes it arranged: the resumed session, the pinned model and effort, and
// the rendered envelope. Acceptance scenario 29 is an argv-level claim, and
// the equivalent claim at this layer is that the configuration reached the
// adapter at all.
type Call struct {
	BindingID  model.ID
	JobID      model.ID
	AttemptID  model.ID
	DeliveryID model.ID
	// ResumedSession is the session the worker held when the turn began, empty
	// for a new conversation.
	ResumedSession model.ProviderSessionID
	Model          model.ConfigValue
	Effort         model.ConfigValue
	Profile        model.PermissionProfile
	ConfigRevision int64
	WorkDir        string
	Envelope       string
	Cancelled      bool
}

// Adapter is a programmable provider.Adapter.
type Adapter struct {
	mu sync.Mutex
	// caps is what Probe reports.
	caps provider.Capabilities
	// scripts holds each binding's remaining scripted turns, consumed FIFO.
	scripts map[model.ID][]Turn
	// fallback is used when a binding's script is exhausted.
	fallback Turn
	// calls records every delivered turn in order.
	calls []Call
	// sessionSeq mints deterministic session IDs.
	sessionSeq int
	// workers tracks live workers so StopWorker and CancelTurn can refuse a
	// handle this adapter does not own, the way a real one must.
	workers map[*worker]bool
	// probes counts Probe calls, so a test can prove a re-probe happened.
	probes int
}

// Option configures a new Adapter.
type Option func(*Adapter)

// WithCapabilities sets what Probe reports.
func WithCapabilities(c provider.Capabilities) Option {
	return func(a *Adapter) { a.caps = c }
}

// WithFallback sets the turn used once a binding's script is exhausted.
func WithFallback(t Turn) Option {
	return func(a *Adapter) { a.fallback = t }
}

// DefaultCapabilities is a fully capable, subscription-authenticated,
// resumable provider.
//
// Resumable rather than warm is deliberate. Warm is the label a version earns
// by passing the warm contract, and a default that handed it out for
// free would let a test assert on a transport no real provider was proven to
// have. A warm fake is one WithCapabilities call away when that is the point of
// the test.
func DefaultCapabilities() provider.Capabilities {
	return provider.Capabilities{
		Executable:       "/nonexistent/fake",
		Version:          "fake-1.0.0",
		Transport:        model.TransportResumable,
		Confinement:      model.ConfinementProviderPolicy,
		AuthClass:        model.AuthSubscription,
		StructuredOutput: true,
		Resume:           true,
		ModelSelection:   true,
		EffortSelection:  true,
	}
}

// New builds a fake adapter.
func New(opts ...Option) *Adapter {
	a := &Adapter{
		caps:    DefaultCapabilities(),
		scripts: map[model.ID][]Turn{},
		workers: map[*worker]bool{},
	}
	for _, o := range opts {
		o(a)
	}
	return a
}

// Script appends turns to a binding's queue.
func (a *Adapter) Script(bindingID model.ID, turns ...Turn) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.scripts[bindingID] = append(a.scripts[bindingID], turns...)
}

// SetCapabilities replaces what Probe reports, so a test can simulate a
// provider upgrade that removed a required capability.
func (a *Adapter) SetCapabilities(c provider.Capabilities) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.caps = c
}

// Calls returns every delivered turn in order.
func (a *Adapter) Calls() []Call {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]Call(nil), a.calls...)
}

// Probes returns how many times Probe was called.
func (a *Adapter) Probes() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.probes
}

// Probe reports the configured capabilities without a model call.
func (a *Adapter) Probe(ctx context.Context, executable string) (provider.Capabilities, error) {
	if err := ctx.Err(); err != nil {
		return provider.Capabilities{}, err
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.probes++
	caps := a.caps
	if executable != "" {
		caps.Executable = executable
	}
	return caps, nil
}

// --- Worker ------------------------------------------------------------

type worker struct {
	req  provider.WorkerRequest
	sink provider.EventSink

	mu      sync.Mutex
	session model.ProviderSessionID
	// cancel is closed by CancelTurn to interrupt the in-flight turn. It is
	// replaced per turn so a cancel that arrives between turns cannot poison
	// the next one — the design cancels a running job, and a queued one is cancelled
	// in the store without ever reaching an adapter.
	cancel  chan struct{}
	running bool
}

func (w *worker) BindingID() model.ID { return w.req.BindingID }

func (w *worker) SessionID() model.ProviderSessionID {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.session
}

func (w *worker) Transport() model.Transport { return w.req.Transport }

// Process reports the zero identity: a fake owns no child.
//
// model.ProcessIdentity.Recorded already reads that as "not enough identity to
// make a restart decision", which is the honest answer and the one the design
// requires — a supervisor must block rather than guess. The fake *child*
// process tests are what exercise the recorded-identity path.
func (w *worker) Process() model.ProcessIdentity { return model.ProcessIdentity{} }

// StartWorker starts a session actor for a binding.
func (a *Adapter) StartWorker(
	ctx context.Context, req provider.WorkerRequest, sink provider.EventSink,
) (provider.Worker, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !req.BindingID.Valid() {
		return nil, fmt.Errorf("%w: worker request has no binding", provider.ErrInvalidResult)
	}
	if sink == nil {
		sink = provider.DiscardSink
	}
	if req.Transport == "" {
		req.Transport = a.caps.Transport
	}
	w := &worker{req: req, sink: sink, session: req.ProviderSessionID}
	a.mu.Lock()
	a.workers[w] = true
	a.mu.Unlock()
	return w, nil
}

// StopWorker releases the worker, retaining its session ID.
func (a *Adapter) StopWorker(_ context.Context, pw provider.Worker) error {
	w, err := a.own(pw)
	if err != nil {
		return err
	}
	a.mu.Lock()
	delete(a.workers, w)
	a.mu.Unlock()
	return nil
}

// CancelTurn interrupts the in-flight turn.
//
// Cancelling a worker with no turn running succeeds and does nothing. the design
// makes cancelling queued work immediate and store-side, so a cancel racing a
// turn that already finished is the normal case, not an error — reporting one
// would make every caller special-case a race it cannot avoid.
func (a *Adapter) CancelTurn(_ context.Context, pw provider.Worker) error {
	w, err := a.own(pw)
	if err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.running && w.cancel != nil {
		select {
		case <-w.cancel:
		default:
			close(w.cancel)
		}
	}
	return nil
}

func (a *Adapter) own(pw provider.Worker) (*worker, error) {
	w, ok := pw.(*worker)
	if !ok {
		return nil, fmt.Errorf("%w: worker was not created by this adapter", provider.ErrNoWorker)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.workers[w] {
		return nil, fmt.Errorf("%w: worker has been stopped", provider.ErrNoWorker)
	}
	return w, nil
}

// --- Turns -------------------------------------------------------------

// SendTurn delivers one prompt and returns when the scripted turn ends.
func (a *Adapter) SendTurn(
	ctx context.Context, pw provider.Worker, req provider.TurnRequest,
) (provider.TurnResult, error) {
	w, err := a.own(pw)
	if err != nil {
		return provider.TurnResult{}, err
	}

	turn := a.nextTurn(w.req.BindingID)

	w.mu.Lock()
	if w.running {
		// One turn at a time per worker is the contract, not an implementation
		// detail: two turns sharing one provider session would corrupt
		// conversation ordering. The store's one-active-job-per-binding
		// index should make this unreachable, so reaching it is a scheduler
		// defect worth failing loudly on.
		w.mu.Unlock()
		return provider.TurnResult{}, fmt.Errorf(
			"%w: binding %s already has a turn in flight", provider.ErrInvalidResult, w.req.BindingID)
	}
	resumed := w.session
	cancel := make(chan struct{})
	w.cancel = cancel
	w.running = true
	w.mu.Unlock()

	call := Call{
		BindingID:      w.req.BindingID,
		JobID:          req.JobID,
		AttemptID:      req.AttemptID,
		DeliveryID:     req.DeliveryID,
		ResumedSession: resumed,
		Model:          w.req.Config.Model,
		Effort:         w.req.Config.Effort,
		Profile:        w.req.Config.Profile,
		ConfigRevision: w.req.Config.Revision,
		WorkDir:        w.req.WorkDir,
		Envelope:       req.Envelope.Render(),
	}

	defer func() {
		w.mu.Lock()
		w.running = false
		w.cancel = nil
		w.mu.Unlock()
	}()

	for _, e := range turn.Events {
		if err := w.sink.Emit(ctx, e); err != nil {
			// Backpressure or shutdown. the design case 5 requires the producer to
			// stop rather than buffer without bound.
			a.record(call)
			return provider.TurnResult{}, err
		}
	}

	if turn.Block != nil {
		select {
		case <-turn.Block:
		case <-cancel:
			call.Cancelled = true
			a.record(call)
			return a.cancelledResult(w, resumed), nil
		case <-ctx.Done():
			call.Cancelled = true
			a.record(call)
			return provider.TurnResult{}, ctx.Err()
		}
	}

	// A cancel that arrived before or during the block still wins even when the
	// block was released in the same instant: a turn Veil asked to stop must
	// not report a result the operator will read as work that completed.
	select {
	case <-cancel:
		call.Cancelled = true
		a.record(call)
		return a.cancelledResult(w, resumed), nil
	default:
	}

	a.record(call)
	return a.finish(w, turn, resumed)
}

func (a *Adapter) record(c Call) {
	a.mu.Lock()
	a.calls = append(a.calls, c)
	a.mu.Unlock()
}

// cancelledResult builds the result of an interrupted turn.
//
// The session is retained, which is the design's rule: cancellation keeps the
// provider session ID unless the provider reports it invalid. Dropping it here
// would make every cancel silently start the next turn in a new conversation.
func (a *Adapter) cancelledResult(w *worker, resumed model.ProviderSessionID) provider.TurnResult {
	return provider.TurnResult{
		ProviderSessionID: resumed,
		Outcome:           provider.OutcomeCancelled,
		Failure: &provider.Failure{
			Class:   provider.FailurePermanent,
			Code:    "cancelled",
			Message: "the turn was cancelled before it produced a result",
		},
	}
}

func (a *Adapter) finish(
	w *worker, turn Turn, resumed model.ProviderSessionID,
) (provider.TurnResult, error) {
	outcome := turn.Outcome
	if outcome == "" {
		outcome = provider.OutcomeSuccess
	}

	if outcome != provider.OutcomeSuccess {
		failure := turn.Failure
		if failure == nil {
			failure = &provider.Failure{
				Class:   provider.FailurePermanent,
				Code:    outcome.String(),
				Message: "scripted " + outcome.String() + " outcome",
			}
		}
		return provider.TurnResult{
			ProviderSessionID: resumed,
			Outcome:           outcome,
			Usage:             turn.Usage,
			Failure:           failure,
		}, nil
	}

	session := resumed
	if turn.NewSession || session == "" {
		session = turn.SessionID
		if session == "" {
			session = a.mintSession()
		}
	} else if turn.SessionID != "" {
		session = turn.SessionID
	}
	w.mu.Lock()
	w.session = session
	w.mu.Unlock()

	raw, err := a.payload(turn)
	if err != nil {
		return provider.TurnResult{}, err
	}
	final, text, malformed := provider.InterpretOutput(raw)

	res := provider.TurnResult{
		ProviderSessionID: session,
		Outcome:           provider.OutcomeSuccess,
		Final:             final,
		Text:              text,
		MalformedReason:   malformed,
		Usage:             turn.Usage,
	}
	if err := res.Validate(); err != nil {
		return provider.TurnResult{}, err
	}
	return res, nil
}

// payload renders the scripted turn as the bytes a provider would emit.
//
// Going through real JSON encoding rather than constructing a FinalOutput
// directly is what makes the malformed path testable with the shipped parser:
// a scripted success travels the same encode/decode round trip a real result
// does, so a schema change that broke parsing could not pass by being applied
// to both sides at once.
func (a *Adapter) payload(turn Turn) (string, error) {
	if turn.UseRawOutput || turn.RawOutput != "" {
		return turn.RawOutput, nil
	}
	message := turn.Message
	if message == "" {
		message = "fake turn complete"
	}
	buf, err := json.Marshal(provider.FinalOutput{Message: message, Mentions: turn.Mentions})
	if err != nil {
		return "", fmt.Errorf("fake: encode scripted result: %w", err)
	}
	return string(buf), nil
}

func (a *Adapter) nextTurn(bindingID model.ID) Turn {
	a.mu.Lock()
	defer a.mu.Unlock()
	queue := a.scripts[bindingID]
	if len(queue) == 0 {
		return a.fallback
	}
	a.scripts[bindingID] = queue[1:]
	return queue[0]
}

func (a *Adapter) mintSession() model.ProviderSessionID {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.sessionSeq++
	return model.ProviderSessionID("fake-session-" + strconv.Itoa(a.sessionSeq))
}

// Package provider holds the adapter contract every provider CLI is driven
// through, and the normalized vocabulary the rest of the coordinator sees.
//
// The contract exists so that provider event formats are "translated inside
// adapters" and "never leak into the scheduler or normalized UI model".
// Everything crossing this boundary is therefore either a model type or a type
// declared here; nothing in this package knows what Claude's stream-json or
// Codex's JSONL look like, and nothing above it may learn.
//
// The package sits beside store and policy in the dependency graph: it imports
// model and nothing higher. In particular it does not import store, because an
// adapter must not be able to write the database — the
// scheduler commits what an adapter reports, through the store's transactional
// operations.
//
// This package ships the contract and the deterministic fake in provider/fake.
// The real Claude and Codex transports are future work, and they will only be
// permitted to satisfy contracts already proven by fixtures, scheduler, and
// supervisor tests.
package provider

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// ErrUnsupported reports a capability the installed provider does not offer.
//
// It is deliberately an error rather than a boolean on a result: the design requires
// Veil to "refuse dispatch if required structured-output, resume, or configured
// model/effort-selection features vanished" and to "show an actionable error
// instead of falling back". A caller that must handle an error cannot silently
// proceed with a weaker guarantee.
var ErrUnsupported = errors.New("provider capability unsupported")

// ErrNoWorker reports an operation against a worker the adapter does not own,
// or one that has already been stopped.
var ErrNoWorker = errors.New("no such provider worker")

// --- Capabilities ------------------------------------------------------

// Capabilities is the recorded, probed answer to what an installed provider
// version can actually do.
//
// Every field is a fact about one executable at one version. A capability that
// could not be established is false, never assumed: the standing rule is that
// an invocation producing no output is `unverified`, which is not success, and
// the project's rule 4 requires unknown capabilities to degrade rather than
// optimistically enable.
type Capabilities struct {
	// Executable is the resolved provider CLI path the probe ran.
	Executable string
	// Version is the provider-reported version string.
	Version string
	// Transport is the strongest delivery mode this version passed its
	// contract for. A warm label appears only for a version with passing
	// warm-contract evidence; everything else is resumable.
	Transport model.Transport
	// Confinement records how strongly the permission profile is enforced.
	// Any failed or unverifiable Veil state/config/runtime/socket deny probe
	// yields provider-policy.
	Confinement model.ConfinementLabel
	// AuthClass is the active provider authentication class. Only
	// subscription may dispatch; Veil refuses rather than falling back.
	AuthClass model.AuthClass
	// StructuredOutput reports that the provider can be given the final-output
	// schema and will honour it. Without it a turn cannot produce routable
	// mentions, so dispatch is refused rather than guessed.
	StructuredOutput bool
	// Resume reports that the provider can continue an existing session by ID.
	// It is the recovery and idle-eviction path for every transport, so its
	// absence disables the binding even when the warm contract passed.
	Resume bool
	// ModelSelection and EffortSelection report that the CLI can express a
	// configured binding model and effort. A CLI that cannot express a value
	// the binding configures makes that binding unavailable rather than
	// silently ignoring it.
	ModelSelection  bool
	EffortSelection bool
}

// Unavailable returns the reasons a binding under these capabilities may not
// dispatch, in the order an operator should act on them.
//
// It returns reasons rather than a bare boolean because the design requires "an
// actionable error": a caller told only "unavailable" has to re-derive what to
// fix, and the two most common causes — logged out, and a configured model the
// CLI cannot express — have completely different remedies.
//
// wantModel and wantEffort say whether the binding's effective configuration
// pins each value. An unset value adds no requirement, because Veil then adds
// no flag at all.
func (c Capabilities) Unavailable(wantModel, wantEffort bool) []string {
	var reasons []string
	if !c.AuthClass.Dispatchable() {
		reasons = append(reasons, fmt.Sprintf(
			"provider authentication is %s; authenticate interactively outside Veil with a paid subscription login",
			orUnknown(c.AuthClass.String())))
	}
	if !c.StructuredOutput {
		reasons = append(reasons,
			"the installed provider version cannot accept the final-output schema, so a turn could not produce routable mentions")
	}
	if !c.Resume {
		reasons = append(reasons,
			"the installed provider version cannot resume a session by ID, so conversation continuity could not survive worker eviction")
	}
	if wantModel && !c.ModelSelection {
		reasons = append(reasons,
			"the binding pins a model the installed provider CLI has no way to express")
	}
	if wantEffort && !c.EffortSelection {
		reasons = append(reasons,
			"the binding pins an effort level the installed provider CLI has no way to express")
	}
	return reasons
}

func orUnknown(s string) string {
	if s == "" {
		return "unknown"
	}
	return s
}

// --- Worker ------------------------------------------------------------

// Worker is one adapter-owned session actor for a binding.
//
// It is an opaque handle rather than a struct because a warm adapter keeps a
// live process behind it and a resumable adapter keeps only a session ID; the
// scheduler must be unable to tell which, or it would grow a second dispatch
// path per transport. The interface exposes exactly what the scheduler
// legitimately needs to record on an attempt.
type Worker interface {
	// BindingID is the binding this worker serves. One worker exists per
	// enabled binding.
	BindingID() model.ID
	// SessionID is the provider session the worker will resume, empty before
	// the first turn establishes one.
	SessionID() model.ProviderSessionID
	// Transport is the delivery mode this worker is actually using. It may be
	// weaker than the binding's configured preference after a probe failure,
	// and that downgrade must stay visible.
	Transport() model.Transport
	// Process is the child identity recorded before the job reaches running.
	// A resumable adapter that has no live child between turns reports a zero
	// value, which model.ProcessIdentity.Recorded already treats as "not
	// enough identity to make a restart decision".
	Process() model.ProcessIdentity
}

// --- Requests ----------------------------------------------------------

// Config is the pinned binding configuration one worker runs under.
//
// It mirrors the immutable model.BindingConfigRevision an attempt records, not
// the binding's current row: the design freezes the effective revision at attempt
// start so a configuration change mid-attempt cannot make that attempt observe
// a partial configuration (acceptance scenario 25).
type Config struct {
	// RevisionID and Revision identify the immutable snapshot this
	// configuration came from, so a diagnostic can name it.
	RevisionID model.ID
	Revision   int64
	// Model and Effort are opaque provider-defined strings already validated
	// syntactically by model.ParseConfigValue. An unset value adds no
	// provider flag or override.
	Model  model.ConfigValue
	Effort model.ConfigValue
	// Profile is the permission profile. Its enforced strength is the
	// adapter's Confinement label, never the profile name.
	Profile model.PermissionProfile
	// ToolsJSON and MCPJSON are the pinned tool and MCP configuration as
	// canonical JSON, opaque above the adapter.
	ToolsJSON string
	MCPJSON   string
	// Instructions is the versioned role-instruction snapshot, appended
	// through the provider's own system-prompt/developer-instructions
	// interface rather than concatenated into the turn text.
	Instructions string
	// InstructionsDigest is the snapshot's SHA-256, carried so an adapter can
	// prove which snapshot a child received without re-hashing it.
	InstructionsDigest string
}

// Limits are the Veil-side resource bounds a worker and its turns run under.
//
// They are Veil's, not the provider's: the design requires hard Veil-side limits on
// turns, tokens, and wall time for anything that touches a provider, and a
// bound enforced only by the provider is a bound Veil cannot promise.
type Limits struct {
	// TurnWallClock bounds one turn. Zero means the caller's context is the
	// only bound, which is correct for the fake adapter and for tests.
	TurnWallClock time.Duration
	// MaxOutputBytes bounds the retained normalized output of one turn.
	// Exceeding it is a failure, never a silent truncation.
	MaxOutputBytes int
	// IdleTimeout evicts an idle provider process while retaining its session
	// ID. Zero disables eviction.
	IdleTimeout time.Duration
}

// WorkerRequest is everything an adapter needs to start or resume a binding's
// session actor.
type WorkerRequest struct {
	BindingID model.ID
	ChannelID model.ID
	Role      model.Name
	Provider  model.Provider
	// Executable is the resolved provider CLI recorded at configuration time.
	Executable string
	// WorkDir is the canonical channel root. It is the child's working
	// directory and is never derived from message content.
	WorkDir string
	// ProviderSessionID is the binding's session to resume. Empty starts a new
	// conversation. It is exclusively owned by this binding.
	ProviderSessionID model.ProviderSessionID
	Config            Config
	Limits            Limits
	// Transport is the capability-probed delivery mode to use.
	Transport model.Transport
	// Env are the non-credential environment variables the profile declares
	// for inheritance, already resolved to name=value pairs.
	//
	// Adapters strip recognized provider credential overrides and must never
	// receive the owner token, database path, socket path, or any Veil
	// state/config/runtime path. Nothing in this struct can carry one,
	// which is a stronger guarantee than remembering not to fill one in.
	Env []string
}

// TurnRequest is one prompt delivery to a worker.
type TurnRequest struct {
	JobID     model.ID
	AttemptID model.ID
	ChainID   model.ID
	// DeliveryID is the stable per-prompt identity that makes duplicate
	// delivery detectable. Veil guarantees exactly-once message and job
	// creation in its database, not exactly-once execution of provider side
	// effects, so this is the evidence an operator reconciles with.
	DeliveryID model.ID
	// Envelope is the deterministic prompt envelope of the design.
	Envelope Envelope
	// OutputSchema is the JSON schema for the final channel result. An adapter
	// that cannot supply it must have reported StructuredOutput false and
	// never been dispatched to.
	OutputSchema string
}

// --- Results -----------------------------------------------------------

// Outcome is the adapter's classification of how a turn ended.
//
// It is deliberately narrower than model.AttemptState. An adapter reports what
// the provider did; whether that becomes completed or completed_with_warning
// is Veil's decision, taken after the secret gate and the final-output schema
// have both had their say. An adapter that could report
// completed_with_warning directly would be deciding a safety outcome from
// outside the gate.
type Outcome string

const (
	// OutcomeSuccess means the provider finished its turn and produced final
	// output. The output may still be schema-invalid; see TurnResult.Final.
	OutcomeSuccess Outcome = "success"
	// OutcomeBlocked means a tool permission was denied. Phase 1
	// non-interactive adapters cannot relay every provider approval, so a
	// denied tool is a visible job outcome the human resolves by changing
	// policy and retrying.
	OutcomeBlocked Outcome = "blocked"
	// OutcomeFailed is a classified provider failure.
	OutcomeFailed Outcome = "failed"
	// OutcomeCancelled means the turn stopped because Veil cancelled it.
	OutcomeCancelled Outcome = "cancelled"
)

var outcomes = []Outcome{OutcomeSuccess, OutcomeBlocked, OutcomeFailed, OutcomeCancelled}

// Valid reports whether o is a defined outcome.
func (o Outcome) Valid() bool {
	for _, v := range outcomes {
		if v == o {
			return true
		}
	}
	return false
}

// String returns the outcome text.
func (o Outcome) String() string { return string(o) }

// AttemptState maps an adapter outcome to the attempt state it implies before
// Veil's own gates run.
//
// Success maps to completed; the scheduler downgrades that to
// completed_with_warning when the schema was violated or the secret gate
// withheld the result. No mapping produces interrupted: that
// state means Veil lost certainty about the turn, which is a
// coordinator conclusion an adapter is in no position to reach.
func (o Outcome) AttemptState() (model.AttemptState, error) {
	switch o {
	case OutcomeSuccess:
		return model.AttemptCompleted, nil
	case OutcomeBlocked:
		return model.AttemptBlocked, nil
	case OutcomeFailed:
		return model.AttemptFailed, nil
	case OutcomeCancelled:
		return model.AttemptCancelled, nil
	default:
		return "", fmt.Errorf("%w: provider outcome %q", model.ErrInvalidEnum, o)
	}
}

// FailureClass says whether Veil may retry a failure without asking a human.
//
// the design limits automatic retry to provider-declared transient failures observed
// before any tool action. Everything else needs human retry, because a turn
// that already ran a tool may have left side effects Veil cannot see and the design
// refuses to replay blindly.
type FailureClass string

const (
	// FailureTransient is a provider-declared transient condition.
	FailureTransient FailureClass = "transient"
	// FailurePermanent covers authentication, configuration, schema,
	// permission, and process errors. A rejected model or effort is
	// permanent by rule: Veil never substitutes another value, resets the
	// session, or falls back to a non-subscription billing path.
	FailurePermanent FailureClass = "permanent"
	// FailureQuota is provider quota exhaustion. It is a non-transient
	// availability failure that waits for owner retry after the provider
	// reset; Veil never purchases extra usage or switches to API billing.
	FailureQuota FailureClass = "quota"
)

// Failure describes a non-success outcome in terms Veil can act on.
type Failure struct {
	Class FailureClass
	// Code is a short stable adapter-defined classifier for the audit trail.
	Code string
	// Message is a redacted, actionable explanation. It never carries
	// credentials, environment values, raw secrets, unrestricted local paths,
	// or provider-private reasoning.
	Message string
	// ToolObserved reports that a tool action ran before the failure. Even a
	// transient class must not auto-retry once this is true.
	ToolObserved bool
}

// Retryable reports whether Veil may retry this failure automatically.
func (f *Failure) Retryable() bool {
	return f != nil && f.Class == FailureTransient && !f.ToolObserved
}

// TurnResult is one finished turn as the adapter saw it.
type TurnResult struct {
	// ProviderSessionID is the session this turn used or established. A
	// successful turn must report it: the binding, not the role name, owns
	// continuity, and a completion that omits it would leave the next turn
	// resuming the wrong conversation (the design, store.requireSessionContinuity).
	ProviderSessionID model.ProviderSessionID
	Outcome           Outcome
	// Final is the parsed, schema-valid structured result. It is nil whenever
	// the provider produced nothing usable as routing data — including the
	// the design case where useful prose arrived that violated the schema.
	Final *FinalOutput
	// Text is the provider's final message text. For a schema-valid result it
	// is Final.Message; for a schema-violating one it is the useful text the design
	// requires Veil to store anyway. Empty when nothing was produced.
	Text string
	// MalformedReason explains why Final is nil despite Text arriving. It is
	// the signal that turns a completion into completed_with_warning, so it is
	// set exactly when the two disagree. Malformed output must never be
	// guessed into an executable mention.
	MalformedReason string
	// Usage is provider-reported token accounting. A metric the provider did
	// not report stays unavailable rather than zero.
	Usage model.Usage
	// ExitStatus is the provider process exit code when one exists.
	ExitStatus int
	// DiagnosticsJSON is sanitized, size-bounded structured context.
	DiagnosticsJSON string
	// Failure describes a blocked, failed, or cancelled outcome. It is nil for
	// success.
	Failure *Failure
}

// Validate checks the internal consistency an adapter must uphold.
//
// It is enforced at the boundary rather than trusted because a real adapter
// parses hostile-shaped provider output: a result claiming success with no
// session, or claiming a parsed final output while also reporting the output
// was malformed, would push a contradiction into the completion transaction
// where store.CompleteAttempt can only reject it after the turn already ran.
func (r TurnResult) Validate() error {
	if !r.Outcome.Valid() {
		return fmt.Errorf("%w: provider outcome %q", model.ErrInvalidEnum, r.Outcome)
	}
	if r.ProviderSessionID != "" {
		if _, err := model.ParseProviderSessionID(r.ProviderSessionID.String()); err != nil {
			return err
		}
	}
	if r.Final != nil && r.MalformedReason != "" {
		return fmt.Errorf(
			"%w: a turn result cannot both parse a final output and report it malformed", ErrInvalidResult)
	}
	if r.Final != nil {
		if err := r.Final.Validate(); err != nil {
			return err
		}
	}
	switch r.Outcome {
	case OutcomeSuccess:
		if r.Failure != nil {
			return fmt.Errorf("%w: a successful turn carries no failure", ErrInvalidResult)
		}
		if r.ProviderSessionID == "" {
			return fmt.Errorf(
				"%w: a successful turn must report the provider session it used", ErrInvalidResult)
		}
		if r.Final == nil && r.MalformedReason == "" {
			return fmt.Errorf(
				"%w: a successful turn produced no final output and gave no reason", ErrInvalidResult)
		}
	default:
		if r.Failure == nil {
			return fmt.Errorf("%w: a %s turn must describe its failure", ErrInvalidResult, r.Outcome)
		}
	}
	return nil
}

// --- Events ------------------------------------------------------------

// Event is one normalized provider activity record on its way to storage.
//
// The Kind vocabulary is model.AttemptEventKind, so an adapter's translation
// is complete before anything above sees it. A provider event type that maps
// to nothing known becomes AttemptEventUnknown — size-bounded and redacted —
// so an upgrade stays diagnosable without letting provider schemas leak into
// scheduler logic.
type Event struct {
	Kind model.AttemptEventKind
	// ProviderEventType is the sanitized provider-specific type retained for
	// --raw diagnostics only. Nothing routes on it.
	ProviderEventType string
	// PayloadJSON is the sanitized, size-bounded payload. Sanitization is
	// The event pipeline; an adapter that has not sanitized a field must not
	// emit it. A withheld event carries no payload at all.
	PayloadJSON string
}

// EventSink receives normalized events as a turn progresses.
//
// Emit returning an error is backpressure or shutdown, not advice: an adapter
// must stop producing and let the turn end rather than buffering without bound
// (the design case 5, the plan).
type EventSink interface {
	Emit(ctx context.Context, e Event) error
}

// EventSinkFunc adapts a function to EventSink.
type EventSinkFunc func(ctx context.Context, e Event) error

// Emit calls f.
func (f EventSinkFunc) Emit(ctx context.Context, e Event) error { return f(ctx, e) }

// DiscardSink drops every event. It exists for tests and for the paths that
// legitimately have nowhere to publish yet; it is never the scheduler's sink.
var DiscardSink EventSink = EventSinkFunc(func(context.Context, Event) error { return nil })

// --- Adapter -----------------------------------------------------------

// Adapter is the contract every provider CLI is driven through.
//
// The shape is the design's, unchanged. Worth stating explicitly because it is
// not obvious from the signatures: SendTurn is synchronous and one turn per
// worker at a time. the design gives a binding one worker and one running turn, and
// the store's partial unique index makes a second active job for a binding
// impossible, so an adapter never needs to multiplex — and must not, because
// two turns sharing one provider session would corrupt conversation ordering.
type Adapter interface {
	// Probe records what the installed executable can do, without a model
	// call. It is the only source of a Capabilities value; nothing may assume
	// one.
	Probe(ctx context.Context, executable string) (Capabilities, error)
	// StartWorker starts or resumes a binding's session actor.
	StartWorker(ctx context.Context, req WorkerRequest, sink EventSink) (Worker, error)
	// SendTurn delivers one prompt and returns when the turn ends.
	SendTurn(ctx context.Context, w Worker, req TurnRequest) (TurnResult, error)
	// CancelTurn interrupts the in-flight turn. the design: cancellation sends an
	// interrupt, waits a bounded grace period, then terminates the process
	// group; the session ID is retained unless the provider reports it
	// invalid.
	CancelTurn(ctx context.Context, w Worker) error
	// StopWorker releases the worker's resources, retaining the session ID.
	StopWorker(ctx context.Context, w Worker) error
}

// ErrInvalidResult reports an adapter result that contradicts itself.
var ErrInvalidResult = errors.New("invalid provider result")

// Registry resolves a provider name to its adapter.
//
// The scheduler holds one and looks a binding's provider up per attempt rather
// than caching an adapter per binding, so an adapter swapped in a test or
// disabled after a failed probe takes effect on the next turn rather than the
// next coordinator start.
type Registry map[model.Provider]Adapter

// Adapter returns the adapter for p.
//
// An unregistered provider is an error rather than a nil adapter: the plan
// rule 4 requires unknown capabilities to fail closed, and a nil returned here
// would fail at the first call with a panic instead of an actionable refusal.
func (r Registry) Adapter(p model.Provider) (Adapter, error) {
	a, ok := r[p]
	if !ok || a == nil {
		return nil, fmt.Errorf("%w: no adapter registered for provider %q", ErrUnsupported, p)
	}
	return a, nil
}

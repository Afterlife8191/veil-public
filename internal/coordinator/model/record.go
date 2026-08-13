package model

import (
	"errors"
	"fmt"
	"time"
)

// ErrInvalidRecord reports a record that violates a structural invariant.
var ErrInvalidRecord = errors.New("invalid record")

// Records in this file mirror the logical schema of the design. They
// are treated as immutable values: the store constructs them, validates them,
// and never mutates one in place. Mutable lifecycle state lives in the
// database row and moves only through the validated transitions in
// transition.go.
//
// Optionality is expressed with zero values rather than pointers or
// database/sql wrappers, because model sits below store in the dependency
// graph and must not import a persistence package. An empty ID,
// an empty ConfigValue, and a zero time.Time all mean "unset"; none of them
// is a legal populated value.

// --- Channel -----------------------------------------------------------

// Limits are the per-channel safety limits from the design.
//
// Every chain check uses the persisted model in the design. Exceeding a limit moves
// a job to quarantined(limit); it never disappears or becomes runnable through
// override.
type Limits struct {
	// MaxHandoffDepth bounds agent-to-agent hops from the human root.
	MaxHandoffDepth int
	// MaxJobsPerChain bounds total jobs in one causal tree. A fan-out to N
	// roles consumes N slots.
	MaxJobsPerChain int
	// MaxQueuedPerBinding bounds durable queue depth for one binding.
	MaxQueuedPerBinding int
	// MaxMessageBytes bounds a single message body. A triggering message
	// over this limit is rejected before job creation and is never
	// truncated.
	MaxMessageBytes int
	// MaxContextBytes bounds the assembled prompt envelope.
	MaxContextBytes int
	// HourlyTurnBudget and HourlyTokenBudget are optional. Zero means no
	// local budget is enforced for that dimension. Phase 1 enforces local
	// turn/token budgets only; it does not estimate USD cost or maintain a
	// model-pricing table.
	HourlyTurnBudget  int
	HourlyTokenBudget int
}

// DefaultLimits returns the configurable defaults from the design.
func DefaultLimits() Limits {
	return Limits{
		MaxHandoffDepth:     8,
		MaxJobsPerChain:     16,
		MaxQueuedPerBinding: 100,
		MaxMessageBytes:     64 * 1024,
		MaxContextBytes:     128 * 1024,
		HourlyTurnBudget:    0,
		HourlyTokenBudget:   0,
	}
}

// Validate rejects limits that would disable a safety property.
func (l Limits) Validate() error {
	// Each required limit must be positive. A zero or negative bound would
	// either stop all work or, worse, read as "unbounded" to a later
	// comparison and silently remove the loop protection the design exists to
	// provide. The optional budgets are the only fields where zero is a
	// legal "not configured".
	for _, f := range []struct {
		name string
		v    int
	}{
		{"max_handoff_depth", l.MaxHandoffDepth},
		{"max_jobs_per_chain", l.MaxJobsPerChain},
		{"max_queued_per_binding", l.MaxQueuedPerBinding},
		{"max_message_bytes", l.MaxMessageBytes},
		{"max_context_bytes", l.MaxContextBytes},
	} {
		if f.v <= 0 {
			return fmt.Errorf("%w: %s must be positive, got %d", ErrInvalidRecord, f.name, f.v)
		}
	}
	for _, f := range []struct {
		name string
		v    int
	}{
		{"hourly_turn_budget", l.HourlyTurnBudget},
		{"hourly_token_budget", l.HourlyTokenBudget},
	} {
		if f.v < 0 {
			return fmt.Errorf("%w: %s must not be negative, got %d", ErrInvalidRecord, f.name, f.v)
		}
	}
	return nil
}

// BudgetWindow is the span the optional hourly budgets of the design are measured
// over. It is a rolling window ending now, not a wall-clock hour: a fixed hour
// would let a channel spend its whole allowance in the last minute of one hour
// and its whole allowance again in the first minute of the next.
const BudgetWindow = time.Hour

// Budget is a channel's measured usage inside BudgetWindow against its
// configured optional limits.
//
// Two properties are worth stating because neither is obvious and both bound
// what this can honestly promise:
//
// The turn budget is a reservation; the token budget is a stop rule. A turn can
// be counted before it runs, so the turn budget is exact. A turn's token cost
// is not knowable until the provider reports it, so the token budget can only
// refuse to start new work once the window is already spent — the window may
// overshoot by the cost of the turns in flight when it tipped over. Phase 1
// enforces local budgets and reports provider quota signals; it does not
// estimate cost, and a limit that pretended to be exact here would be
// the more dangerous kind of wrong.
//
// Exhaustion throttles; it never quarantines. the design's chain checks move a job to
// the terminal quarantined(limit), because a chain that has spent its depth or
// job count cannot recover — continuing needs a new owner message. An hourly
// budget recovers on its own as the window rolls, so a job held by one stays
// queued and starts when there is room. Quarantining it would make a rate limit
// permanent.
type Budget struct {
	// TurnLimit and TokenLimit are the channel's configured budgets. Zero
	// means that dimension is not budgeted.
	TurnLimit  int
	TokenLimit int
	// TurnsUsed counts provider turns started inside the window, including
	// turns claimed but not yet reported, so two bindings cannot both spend
	// the last slot.
	TurnsUsed int
	// TokensUsed sums reported input and output tokens inside the window.
	//
	// Cache counters are recorded on the attempt but not charged here. Their
	// relationship to the input count differs by provider — the provider spikes recorded
	// Codex's cached tokens as a *subset* of input (openai/codex#19022) after
	// a ledger that summed all four produced figures that could not be
	// reconciled against the fixtures — and a budget that double-counts on one
	// provider and not the other is worse than one that charges a consistent,
	// stated subset. See an early harness bug.
	TokensUsed int64
}

// TurnsExhausted reports whether the turn budget has no room left.
func (b Budget) TurnsExhausted() bool { return b.TurnLimit > 0 && b.TurnsUsed >= b.TurnLimit }

// TokensExhausted reports whether the token budget has no room left.
func (b Budget) TokensExhausted() bool {
	return b.TokenLimit > 0 && b.TokensUsed >= int64(b.TokenLimit)
}

// Exhausted reports whether either configured budget has no room left.
func (b Budget) Exhausted() bool { return b.TurnsExhausted() || b.TokensExhausted() }

// Reason describes the exhausted dimension for an operator, or "" when there is
// room. It names the numbers because "budget exhausted" alone leaves the
// operator unable to tell which limit to raise.
func (b Budget) Reason() string {
	switch {
	case b.TurnsExhausted():
		return fmt.Sprintf("the channel's hourly turn budget is spent (%d of %d in the last hour)",
			b.TurnsUsed, b.TurnLimit)
	case b.TokensExhausted():
		return fmt.Sprintf("the channel's hourly token budget is spent (%d of %d in the last hour)",
			b.TokensUsed, b.TokenLimit)
	default:
		return ""
	}
}

// Channel is a coordination namespace bound to one canonical project root.
type Channel struct {
	ID   ID
	Name Name
	// Root is the project root with symlinks already evaluated. Phase 1
	// permits one channel per root and one root per channel, so this column
	// carries a uniqueness constraint.
	Root         string
	DispatchMode DispatchMode
	Lifecycle    ChannelLifecycle
	Limits       Limits
	// NextSeq is the next channel-local message sequence to allocate. The
	// integer sequence is the only channel ordering authority; timestamps
	// are informational.
	NextSeq   int64
	CreatedAt time.Time
	UpdatedAt time.Time
}

// Validate checks the channel's structural invariants.
func (c Channel) Validate() error {
	if !c.ID.Valid() {
		return fmt.Errorf("%w: channel id %q", ErrInvalidRecord, c.ID)
	}
	if _, err := ParseName("channel name", c.Name.String()); err != nil {
		return err
	}
	if c.Root == "" {
		return fmt.Errorf("%w: channel root must not be empty", ErrInvalidRecord)
	}
	if !c.DispatchMode.Valid() {
		return fmt.Errorf("%w: dispatch mode %q", ErrInvalidEnum, c.DispatchMode)
	}
	if !c.Lifecycle.Valid() {
		return fmt.Errorf("%w: channel lifecycle %q", ErrInvalidEnum, c.Lifecycle)
	}
	if c.NextSeq < 1 {
		return fmt.Errorf("%w: next_seq must be >= 1, got %d", ErrInvalidRecord, c.NextSeq)
	}
	return c.Limits.Validate()
}

// --- Chain -------------------------------------------------------------

// Chain is the bounded causal tree rooted at one human message.
//
// Every human message mints a new chain, including one that creates no job.
// Messages and jobs produced by an agent turn inherit the triggering job's
// chain; they never mint a new one.
type Chain struct {
	ID        ID
	ChannelID ID
	// RootMessageID is the human message that minted this chain.
	RootMessageID ID
	// JobCount is the number of jobs reserved in this tree so far. It is
	// reserved in the same transaction as message and job creation, so two
	// concurrent appends cannot both pass the budget check.
	JobCount  int
	State     ChainState
	CreatedAt time.Time
}

// Validate checks the chain's structural invariants.
func (c Chain) Validate() error {
	if !c.ID.Valid() {
		return fmt.Errorf("%w: chain id %q", ErrInvalidRecord, c.ID)
	}
	if !c.ChannelID.Valid() {
		return fmt.Errorf("%w: chain channel id %q", ErrInvalidRecord, c.ChannelID)
	}
	if !c.RootMessageID.Valid() {
		return fmt.Errorf("%w: chain root message id %q", ErrInvalidRecord, c.RootMessageID)
	}
	if c.JobCount < 0 {
		return fmt.Errorf("%w: chain job_count must not be negative, got %d", ErrInvalidRecord, c.JobCount)
	}
	if !c.State.Valid() {
		return fmt.Errorf("%w: chain state %q", ErrInvalidEnum, c.State)
	}
	return nil
}

// --- Binding -----------------------------------------------------------

// Binding connects one channel-local role to one provider session.
//
// The binding, not the global role name, owns provider session continuity: a
// Codex builder in one channel and a Codex builder in another have
// unrelated session IDs and histories.
type Binding struct {
	ID        ID
	ChannelID ID
	Role      Name
	Provider  Provider
	// Executable is the resolved provider CLI path recorded at
	// configuration time.
	Executable string
	// EffectiveConfigRevision is the revision new attempts start under.
	// PendingConfigRevision is a newer immutable revision waiting for a
	// running attempt to finish; only the newest pending revision activates.
	// Empty means none.
	EffectiveConfigRevision ID
	PendingConfigRevision   ID
	// ProviderSessionID is opaque and exclusively owned by this binding.
	// Empty means no session exists yet or it was explicitly reset.
	ProviderSessionID ProviderSessionID
	WorkerState       WorkerState
	// Transport is the adapter's declared delivery mode. A warm label
	// appears only for a version with passing warm-contract evidence.
	Transport Transport
	// Confinement records how strongly the permission profile is actually
	// enforced. Any failed or unverifiable probe yields provider-policy.
	Confinement ConfinementLabel
	Enabled     bool
	CreatedAt   time.Time
	UpdatedAt   time.Time
}

// Validate checks the binding's structural invariants.
func (b Binding) Validate() error {
	if !b.ID.Valid() {
		return fmt.Errorf("%w: binding id %q", ErrInvalidRecord, b.ID)
	}
	if !b.ChannelID.Valid() {
		return fmt.Errorf("%w: binding channel id %q", ErrInvalidRecord, b.ChannelID)
	}
	if _, err := ParseName("role", b.Role.String()); err != nil {
		return err
	}
	if !b.Provider.Valid() {
		return fmt.Errorf("%w: provider %q", ErrInvalidEnum, b.Provider)
	}
	if b.Executable == "" {
		return fmt.Errorf("%w: binding executable must not be empty", ErrInvalidRecord)
	}
	if !b.WorkerState.Valid() {
		return fmt.Errorf("%w: worker state %q", ErrInvalidEnum, b.WorkerState)
	}
	if !b.Transport.Valid() {
		return fmt.Errorf("%w: transport %q", ErrInvalidEnum, b.Transport)
	}
	if !b.Confinement.Valid() {
		return fmt.Errorf("%w: confinement label %q", ErrInvalidEnum, b.Confinement)
	}
	if b.EffectiveConfigRevision != "" && !b.EffectiveConfigRevision.Valid() {
		return fmt.Errorf("%w: effective config revision %q", ErrInvalidRecord, b.EffectiveConfigRevision)
	}
	if b.PendingConfigRevision != "" && !b.PendingConfigRevision.Valid() {
		return fmt.Errorf("%w: pending config revision %q", ErrInvalidRecord, b.PendingConfigRevision)
	}
	if b.ProviderSessionID != "" {
		if _, err := ParseProviderSessionID(b.ProviderSessionID.String()); err != nil {
			return err
		}
	}
	return nil
}

// BindingConfigRevision is an immutable snapshot of a binding's configuration.
//
// Revisions are monotonic per binding. Each attempt records the effective
// revision when it starts, so a configuration change during a running attempt
// cannot make that attempt observe a partial configuration (acceptance
// scenario 25).
type BindingConfigRevision struct {
	ID        ID
	BindingID ID
	// Revision is a per-binding monotonic counter starting at 1.
	Revision int64
	// Model and Effort are opaque provider-defined strings validated only
	// syntactically. Unset means the provider CLI's own default
	// under the authenticated subscription — Veil adds no flag.
	Model  ConfigValue
	Effort ConfigValue
	// Profile is the permission profile this revision pins.
	Profile PermissionProfile
	// ToolsJSON and MCPJSON hold the pinned tool and MCP configuration as
	// canonical JSON. They are opaque to model.
	ToolsJSON string
	MCPJSON   string
	// InstructionsSnapshot is the versioned role-instruction text; Digest is
	// its SHA-256 in lowercase hex; Source describes where it came from.
	InstructionsSnapshot string
	InstructionsDigest   string
	InstructionsSource   string
	// ResetsSession records that this revision changed role instructions and
	// therefore requires an explicit provider session reset. Model and effort
	// changes never set it: recorded spike evidence shows both providers resume
	// the same session across a model change.
	ResetsSession bool
	CreatedAt     time.Time
	// ActivatedAt is set when the revision becomes effective. SupersededAt is
	// set when a newer pending revision visibly replaces this one before it
	// ever activated. Both zero means pending.
	ActivatedAt  time.Time
	SupersededAt time.Time
}

const sha256HexLen = 64

// Validate checks the revision's structural invariants.
func (r BindingConfigRevision) Validate() error {
	if !r.ID.Valid() {
		return fmt.Errorf("%w: config revision id %q", ErrInvalidRecord, r.ID)
	}
	if !r.BindingID.Valid() {
		return fmt.Errorf("%w: config revision binding id %q", ErrInvalidRecord, r.BindingID)
	}
	if r.Revision < 1 {
		return fmt.Errorf("%w: config revision must be >= 1, got %d", ErrInvalidRecord, r.Revision)
	}
	if r.Model.Set() {
		if _, err := ParseConfigValue("model", r.Model.String()); err != nil {
			return err
		}
	}
	if r.Effort.Set() {
		if _, err := ParseConfigValue("effort", r.Effort.String()); err != nil {
			return err
		}
	}
	if !r.Profile.Valid() {
		return fmt.Errorf("%w: permission profile %q", ErrInvalidEnum, r.Profile)
	}
	if len(r.InstructionsDigest) != sha256HexLen {
		return fmt.Errorf("%w: instructions digest must be %d lowercase hex characters, got %d",
			ErrInvalidRecord, sha256HexLen, len(r.InstructionsDigest))
	}
	for i := 0; i < len(r.InstructionsDigest); i++ {
		if !isLowerHex(r.InstructionsDigest[i]) {
			return fmt.Errorf("%w: instructions digest must be lowercase hex", ErrInvalidRecord)
		}
	}
	// A revision cannot both have activated and have been superseded before
	// activating; those are mutually exclusive ends of a pending revision.
	if !r.ActivatedAt.IsZero() && !r.SupersededAt.IsZero() {
		return fmt.Errorf("%w: config revision is both activated and superseded", ErrInvalidRecord)
	}
	return nil
}

// Pending reports whether the revision has neither activated nor been
// superseded.
func (r BindingConfigRevision) Pending() bool {
	return r.ActivatedAt.IsZero() && r.SupersededAt.IsZero()
}

// HandoffRule is one allowed agent-to-agent role edge in a channel.
// The default is deny: with no matching row, no
// agent-to-agent mention creates a runnable job.
type HandoffRule struct {
	ID        ID
	ChannelID ID
	FromRole  Name
	ToRole    Name
	CreatedAt time.Time
}

// Validate checks the rule's structural invariants.
func (h HandoffRule) Validate() error {
	if !h.ID.Valid() {
		return fmt.Errorf("%w: handoff rule id %q", ErrInvalidRecord, h.ID)
	}
	if !h.ChannelID.Valid() {
		return fmt.Errorf("%w: handoff rule channel id %q", ErrInvalidRecord, h.ChannelID)
	}
	if _, err := ParseName("from role", h.FromRole.String()); err != nil {
		return err
	}
	if _, err := ParseName("to role", h.ToRole.String()); err != nil {
		return err
	}
	return nil
}

// --- Message and mention -----------------------------------------------

// Message is an immutable channel event.
type Message struct {
	ID        ID
	ChannelID ID
	// Seq is the channel-local monotonic sequence. It is the only ordering
	// authority for a channel.
	Seq  int64
	Kind MessageKind
	// Origin distinguishes a native v2 message from a v1 import.
	Origin MessageOrigin
	// AuthorType and AuthorID are derived from the operation, never from
	// request data. AuthorID names the binding for an agent message
	// and is empty for a system message.
	AuthorType AuthorType
	AuthorID   ID
	// Body is the Markdown body. It is empty for a withheld tombstone: the
	// raw match, its completing bytes, and unchecked provider output never
	// reach SQLite.
	Body            string
	ParentMessageID ID
	// ChainID is the work chain this message belongs to. It is empty for one
	// case and one only: a coordinator-authored system event caused by no job —
	// a configuration revision, a pause, a handoff-edge change. A chain
	// is defined by its human root and bounds the automatic work under it, so an
	// administrative audit event roots nothing and joins nothing. A system
	// message emitted while executing a job still inherits that job's chain.
	ChainID ID
	// RequestKey is the client idempotency key that created this message.
	// Its uniqueness constraint is what makes a retried post return the
	// original result instead of appending twice. Empty for messages
	// the coordinator generates itself.
	RequestKey IdempotencyKey
	// WithheldFindingID references the redacted finding that caused a
	// withheld tombstone. Set only when Kind is MessageWithheld.
	WithheldFindingID ID
	// LegacyJSON carries inert v1 frontmatter preserved by an import. It is
	// never trusted as v2 authorship or routing.
	LegacyJSON string
	CreatedAt  time.Time
}

// Validate checks the message's structural invariants.
func (m Message) Validate() error {
	if !m.ID.Valid() {
		return fmt.Errorf("%w: message id %q", ErrInvalidRecord, m.ID)
	}
	if !m.ChannelID.Valid() {
		return fmt.Errorf("%w: message channel id %q", ErrInvalidRecord, m.ChannelID)
	}
	if m.Seq < 1 {
		return fmt.Errorf("%w: message seq must be >= 1, got %d", ErrInvalidRecord, m.Seq)
	}
	if !m.Kind.Valid() {
		return fmt.Errorf("%w: message kind %q", ErrInvalidEnum, m.Kind)
	}
	if !m.Origin.Valid() {
		return fmt.Errorf("%w: message origin %q", ErrInvalidEnum, m.Origin)
	}
	if !m.AuthorType.Valid() {
		return fmt.Errorf("%w: author type %q", ErrInvalidEnum, m.AuthorType)
	}
	// Only a system event may be chainless. A human or agent message
	// without a chain would escape the depth and job-count budgets entirely,
	// which is why the absence is permitted for exactly one author type rather
	// than treated as optional.
	switch {
	case m.ChainID != "":
		if !m.ChainID.Valid() {
			return fmt.Errorf("%w: message chain id %q", ErrInvalidRecord, m.ChainID)
		}
	case m.AuthorType != AuthorSystem:
		return fmt.Errorf("%w: a %s message requires a chain id", ErrInvalidRecord, m.AuthorType)
	}
	// An agent message must name the binding that produced it; a system
	// message must not claim one. This is the structural half of the rule
	// that no API field can select or override authorship.
	switch m.AuthorType {
	case AuthorAgent:
		if !m.AuthorID.Valid() {
			return fmt.Errorf("%w: agent message requires an author binding id", ErrInvalidRecord)
		}
	case AuthorSystem:
		if m.AuthorID != "" {
			return fmt.Errorf("%w: system message must not carry an author id", ErrInvalidRecord)
		}
	}
	if m.ParentMessageID != "" && !m.ParentMessageID.Valid() {
		return fmt.Errorf("%w: parent message id %q", ErrInvalidRecord, m.ParentMessageID)
	}
	if m.RequestKey != "" {
		if _, err := ParseIdempotencyKey(m.RequestKey.String()); err != nil {
			return err
		}
	}
	// A withheld tombstone must carry no body and must reference its
	// redacted finding; anything else would either leak the withheld content
	// or leave the tombstone unexplainable.
	if m.Kind == MessageWithheld {
		if m.Body != "" {
			return fmt.Errorf("%w: withheld message must have an empty body", ErrInvalidRecord)
		}
		if !m.WithheldFindingID.Valid() {
			return fmt.Errorf("%w: withheld message requires a finding reference", ErrInvalidRecord)
		}
	} else if m.WithheldFindingID != "" {
		return fmt.Errorf("%w: only a withheld message may reference a withheld finding", ErrInvalidRecord)
	}
	if m.Origin != OriginLegacyV1 && m.LegacyJSON != "" {
		return fmt.Errorf("%w: only a legacy_v1 message may carry legacy metadata", ErrInvalidRecord)
	}
	return nil
}

// Mention is structured routing data attached to a message.
//
// The rendered chat shows @role, but the coordinator never reparses an
// agent's prose after storage: routing reads these columns.
type Mention struct {
	ID        ID
	MessageID ID
	ChannelID ID
	// TargetRole is the mentioned channel-local role.
	TargetRole Name
	Task       string
	// RequestedPriority is what the author asked for; EffectivePriority is
	// what the queue uses. They differ exactly when an agent requested
	// urgent, which is always clamped to normal.
	RequestedPriority Priority
	EffectivePriority Priority
	Resolution        MentionResolution
	// ResolutionDetail is a short human-readable reason. It never carries a
	// raw secret or provider output.
	ResolutionDetail string
	// JobID is the job this mention created, empty when the resolution
	// created none.
	JobID     ID
	CreatedAt time.Time
}

// Downgraded reports whether the author's requested priority was clamped.
//
// This is the visible priority_downgraded signal the design requires;
// it is derived rather than stored so it can never disagree with the
// priorities actually recorded.
func (m Mention) Downgraded() bool {
	return m.RequestedPriority != m.EffectivePriority
}

// Validate checks the mention's structural invariants.
func (m Mention) Validate() error {
	if !m.ID.Valid() {
		return fmt.Errorf("%w: mention id %q", ErrInvalidRecord, m.ID)
	}
	if !m.MessageID.Valid() {
		return fmt.Errorf("%w: mention message id %q", ErrInvalidRecord, m.MessageID)
	}
	if !m.ChannelID.Valid() {
		return fmt.Errorf("%w: mention channel id %q", ErrInvalidRecord, m.ChannelID)
	}
	if _, err := ParseName("mention target role", m.TargetRole.String()); err != nil {
		return err
	}
	if !m.RequestedPriority.Valid() {
		return fmt.Errorf("%w: requested priority %q", ErrInvalidEnum, m.RequestedPriority)
	}
	if !m.EffectivePriority.Valid() {
		return fmt.Errorf("%w: effective priority %q", ErrInvalidEnum, m.EffectivePriority)
	}
	// Priority may only ever be clamped downward. An effective urgent from a
	// requested normal would mean the coordinator escalated work nobody
	// asked to escalate.
	if m.RequestedPriority == PriorityNormal && m.EffectivePriority == PriorityUrgent {
		return fmt.Errorf("%w: effective priority may not exceed the requested priority", ErrInvalidRecord)
	}
	if !m.Resolution.Valid() {
		return fmt.Errorf("%w: mention resolution %q", ErrInvalidEnum, m.Resolution)
	}
	// The resolution and the job reference must agree, or a client could not
	// tell whether an unresolved mention quietly created work.
	if m.Resolution.CreatesJob() {
		if !m.JobID.Valid() {
			return fmt.Errorf("%w: resolution %q must reference its job", ErrInvalidRecord, m.Resolution)
		}
	} else if m.JobID != "" {
		return fmt.Errorf("%w: resolution %q must not reference a job", ErrInvalidRecord, m.Resolution)
	}
	return nil
}

// --- Job ---------------------------------------------------------------

// Job is a durable work item for one role binding.
type Job struct {
	ID        ID
	ChannelID ID
	BindingID ID
	Kind      JobKind
	ChainID   ID
	// HandoffDepth is agent-to-agent hops since the human root. A job
	// created directly by the human root has depth 0.
	HandoffDepth int
	// OriginMentionID is the mention that created this job. Empty for a
	// system job. Its uniqueness constraint makes mention-to-job creation
	// exactly once.
	OriginMentionID ID
	// SystemTask names the coordinator work a system job performs, and is
	// empty for a mention job. The pairing is the mirror of OriginMentionID's
	// and is enforced by the schema as well (migration 4).
	SystemTask SystemTask
	State      JobState
	// QuarantineCause is set exactly when State is quarantined.
	QuarantineCause QuarantineCause
	// Priority is the effective queue priority. Only owner messages may
	// create effective urgent work.
	Priority Priority
	// QueueSeq is a monotonic ticket allocated on every entry into queued.
	//
	// The queue orders by (urgent first, QueueSeq ascending) rather than by
	// job ID. Retry re-queues an existing job, and a time-ordered ID would
	// send that old job to the front of the line ahead of work submitted
	// while it was failing. A fresh ticket per entry keeps FIFO honest
	// across retries.
	QueueSeq  int64
	CreatedAt time.Time
	UpdatedAt time.Time
}

// Validate checks the job's structural invariants.
func (j Job) Validate() error {
	if !j.ID.Valid() {
		return fmt.Errorf("%w: job id %q", ErrInvalidRecord, j.ID)
	}
	if !j.ChannelID.Valid() {
		return fmt.Errorf("%w: job channel id %q", ErrInvalidRecord, j.ChannelID)
	}
	if !j.BindingID.Valid() {
		return fmt.Errorf("%w: job binding id %q", ErrInvalidRecord, j.BindingID)
	}
	if !j.Kind.Valid() {
		return fmt.Errorf("%w: job kind %q", ErrInvalidEnum, j.Kind)
	}
	if !j.ChainID.Valid() {
		return fmt.Errorf("%w: job chain id %q", ErrInvalidRecord, j.ChainID)
	}
	if j.HandoffDepth < 0 {
		return fmt.Errorf("%w: handoff depth must not be negative, got %d", ErrInvalidRecord, j.HandoffDepth)
	}
	if !j.State.Valid() {
		return fmt.Errorf("%w: job state %q", ErrInvalidEnum, j.State)
	}
	if !j.Priority.Valid() {
		return fmt.Errorf("%w: job priority %q", ErrInvalidEnum, j.Priority)
	}
	// The cause/state pairing rule is the same one enforced at creation, and
	// it must continue to hold for every later read of the row.
	if j.State == JobQuarantined {
		if !j.QuarantineCause.Valid() {
			return fmt.Errorf("%w: quarantined job requires a valid cause, got %q", ErrInvalidRecord, j.QuarantineCause)
		}
	} else if j.QuarantineCause != "" {
		return fmt.Errorf("%w: job state %q must not carry a quarantine cause", ErrInvalidRecord, j.State)
	}
	// A mention job must name its origin mention; a system job must not
	// claim one, because a system job is coordinator work with owner
	// authority rather than routed work.
	switch j.Kind {
	case JobKindMention:
		if !j.OriginMentionID.Valid() {
			return fmt.Errorf("%w: mention job requires an origin mention id", ErrInvalidRecord)
		}
		if j.SystemTask != "" {
			return fmt.Errorf("%w: mention job must not carry a system task", ErrInvalidRecord)
		}
	case JobKindSystem:
		if j.OriginMentionID != "" {
			return fmt.Errorf("%w: system job must not carry an origin mention id", ErrInvalidRecord)
		}
		// A system job that does not name its task cannot be executed: the
		// scheduler would have claimed work with no way to know what it is.
		if !j.SystemTask.Valid() {
			return fmt.Errorf("%w: system job requires a valid system task, got %q",
				ErrInvalidRecord, j.SystemTask)
		}
	}
	return nil
}

// JobEvent is one append-only job lifecycle audit record.
type JobEvent struct {
	ID    ID
	JobID ID
	// Seq is a per-job monotonic event sequence.
	Seq  int64
	Kind JobEventKind
	// FromState and ToState are set for a state_change and empty otherwise.
	FromState JobState
	ToState   JobState
	// ActorType records who caused the event, derived from the operation.
	ActorType AuthorType
	ActorID   ID
	// Reason is the audited justification. It is mandatory for an override
	// (acceptance scenario 24).
	Reason string
	// DetailJSON is bounded, sanitized structured context.
	DetailJSON string
	CreatedAt  time.Time
}

// Validate checks the job event's structural invariants.
func (e JobEvent) Validate() error {
	if !e.ID.Valid() {
		return fmt.Errorf("%w: job event id %q", ErrInvalidRecord, e.ID)
	}
	if !e.JobID.Valid() {
		return fmt.Errorf("%w: job event job id %q", ErrInvalidRecord, e.JobID)
	}
	if e.Seq < 1 {
		return fmt.Errorf("%w: job event seq must be >= 1, got %d", ErrInvalidRecord, e.Seq)
	}
	if !e.Kind.Valid() {
		return fmt.Errorf("%w: job event kind %q", ErrInvalidEnum, e.Kind)
	}
	if !e.ActorType.Valid() {
		return fmt.Errorf("%w: job event actor type %q", ErrInvalidEnum, e.ActorType)
	}
	if e.Kind == JobEventStateChange {
		if !e.ToState.Valid() {
			return fmt.Errorf("%w: state_change event requires a to_state", ErrInvalidRecord)
		}
		// FromState is empty only for the creation event, where there is no
		// previous state to record.
		if e.FromState != "" && !e.FromState.Valid() {
			return fmt.Errorf("%w: job event from_state %q", ErrInvalidEnum, e.FromState)
		}
	}
	if e.Kind == JobEventOverride && e.Reason == "" {
		return fmt.Errorf("%w: override event requires an audited reason", ErrInvalidRecord)
	}
	return nil
}

// --- Attempt -----------------------------------------------------------

// ProcessIdentity is the evidence needed to decide, after a coordinator
// restart, whether a recorded child is still the same process.
//
// All three of boot ID, PID start time, and process-group membership must
// match before Veil signals anything. A mismatch proves the recorded child is
// gone and must never kill the replacement process that reused its PID.
type ProcessIdentity struct {
	PID  int
	PGID int
	// BootID is the Linux boot identifier. A different boot means every
	// recorded PID refers to a process that cannot still exist.
	BootID string
	// StartTicks is the process start time from /proc/<pid>/stat field 22,
	// which distinguishes a reused PID from the original process.
	StartTicks uint64
	Executable string
}

// Recorded reports whether enough identity was captured to make a restart
// decision. Anything less must block the binding rather than guess.
func (p ProcessIdentity) Recorded() bool {
	return p.PID > 0 && p.PGID > 0 && p.BootID != "" && p.StartTicks > 0
}

// Usage holds provider-reported token accounting for one attempt.
//
// Every field is optional because providers do not all report every metric.
// A metric the provider did not report stays Unavailable rather than being
// recorded as zero, which would silently understate usage.
type Usage struct {
	InputTokens       int64
	OutputTokens      int64
	CacheCreateTokens int64
	CacheReadTokens   int64
	// Available names the fields the provider actually reported.
	Available map[string]bool
}

// JobAttempt is one provider invocation under a job.
type JobAttempt struct {
	ID    ID
	JobID ID
	// ChannelID and BindingID duplicate the attempt's job so the schema can
	// tie the attempt, its job, and its configuration revision to one binding
	// and one channel with composite foreign keys. Neither is caller data:
	// both are read from the job when the attempt starts, and the schema
	// refuses a pair that disagrees with it.
	ChannelID ID
	BindingID ID
	// AttemptNumber is a per-job monotonic counter starting at 1.
	AttemptNumber int
	// ConfigRevisionID is the immutable binding configuration this attempt
	// runs under. It is recorded when the attempt starts and never changes,
	// so a configuration change mid-attempt cannot make it observe a partial
	// configuration (acceptance scenario 25).
	ConfigRevisionID ID
	Provider         Provider
	ProviderVersion  string
	Transport        Transport
	State            AttemptState
	// ProviderSessionID is the session this attempt used or established.
	ProviderSessionID ProviderSessionID
	// DeliveryID is the stable per-prompt identity that makes duplicate
	// delivery detectable.
	DeliveryID ID
	Process    ProcessIdentity
	Usage      Usage
	// DiagnosticsJSON is sanitized, size-bounded diagnostic context. It
	// never contains credentials, environment values, raw secrets,
	// unrestricted paths, or provider-private reasoning.
	DiagnosticsJSON string
	StartedAt       time.Time
	EndedAt         time.Time
}

// Validate checks the attempt's structural invariants.
func (a JobAttempt) Validate() error {
	if !a.ID.Valid() {
		return fmt.Errorf("%w: attempt id %q", ErrInvalidRecord, a.ID)
	}
	if !a.JobID.Valid() {
		return fmt.Errorf("%w: attempt job id %q", ErrInvalidRecord, a.JobID)
	}
	if !a.ChannelID.Valid() {
		return fmt.Errorf("%w: attempt channel id %q", ErrInvalidRecord, a.ChannelID)
	}
	if !a.BindingID.Valid() {
		return fmt.Errorf("%w: attempt binding id %q", ErrInvalidRecord, a.BindingID)
	}
	if a.AttemptNumber < 1 {
		return fmt.Errorf("%w: attempt number must be >= 1, got %d", ErrInvalidRecord, a.AttemptNumber)
	}
	if !a.ConfigRevisionID.Valid() {
		return fmt.Errorf("%w: attempt config revision id %q", ErrInvalidRecord, a.ConfigRevisionID)
	}
	if !a.Provider.Valid() {
		return fmt.Errorf("%w: provider %q", ErrInvalidEnum, a.Provider)
	}
	if !a.Transport.Valid() {
		return fmt.Errorf("%w: transport %q", ErrInvalidEnum, a.Transport)
	}
	if !a.State.Valid() {
		return fmt.Errorf("%w: attempt state %q", ErrInvalidEnum, a.State)
	}
	if !a.DeliveryID.Valid() {
		return fmt.Errorf("%w: attempt delivery id %q", ErrInvalidRecord, a.DeliveryID)
	}
	if a.ProviderSessionID != "" {
		if _, err := ParseProviderSessionID(a.ProviderSessionID.String()); err != nil {
			return err
		}
	}
	if a.State.Terminal() && a.EndedAt.IsZero() {
		return fmt.Errorf("%w: terminal attempt requires an end time", ErrInvalidRecord)
	}
	if !a.State.Terminal() && !a.EndedAt.IsZero() {
		return fmt.Errorf("%w: non-terminal attempt must not have an end time", ErrInvalidRecord)
	}
	return nil
}

// AttemptEvent is one bounded, sanitized provider activity record retained for
// watch and logs.
type AttemptEvent struct {
	ID        ID
	AttemptID ID
	// Seq is a per-attempt monotonic sequence, independent of channel
	// message ordering.
	Seq  int64
	Kind AttemptEventKind
	// Cursor is the durable, globally monotonic stream cursor. Clients
	// reconnect on it rather than on timestamps or provider ordering.
	Cursor int64
	// ProviderEventType is the sanitized provider-specific type retained for
	// --raw diagnostics. It never reaches scheduler logic.
	ProviderEventType string
	// PayloadJSON is the sanitized, size-bounded payload. Sanitization
	// happens before the record is committed, and it is committed before it
	// is published.
	PayloadJSON string
	CreatedAt   time.Time
}

// Validate checks the attempt event's structural invariants.
func (e AttemptEvent) Validate() error {
	if !e.ID.Valid() {
		return fmt.Errorf("%w: attempt event id %q", ErrInvalidRecord, e.ID)
	}
	if !e.AttemptID.Valid() {
		return fmt.Errorf("%w: attempt event attempt id %q", ErrInvalidRecord, e.AttemptID)
	}
	if e.Seq < 1 {
		return fmt.Errorf("%w: attempt event seq must be >= 1, got %d", ErrInvalidRecord, e.Seq)
	}
	if e.Cursor < 1 {
		return fmt.Errorf("%w: attempt event cursor must be >= 1, got %d", ErrInvalidRecord, e.Cursor)
	}
	if !e.Kind.Valid() {
		return fmt.Errorf("%w: attempt event kind %q", ErrInvalidEnum, e.Kind)
	}
	// A withheld event exists precisely to stand in for content that must not
	// be stored, so it must carry no payload at all.
	if e.Kind == AttemptEventWithheld && e.PayloadJSON != "" {
		return fmt.Errorf("%w: withheld attempt event must carry no payload", ErrInvalidRecord)
	}
	return nil
}

// --- Findings ----------------------------------------------------------

// Finding is a redacted scanner or policy finding.
//
// A finding carries category, location, rule, confidence, disposition, and a
// redacted snippet only. Re-leaking the matched value into storage or output
// is the single failure this record exists to prevent.
type Finding struct {
	ID        ID
	ChannelID ID
	// MessageID, JobID, and AttemptID scope the finding. Any may be empty.
	MessageID ID
	JobID     ID
	AttemptID ID
	// Category and Rule identify what matched. Rule metadata, not severity,
	// selects the Disposition.
	Category    string
	Rule        string
	Confidence  FindingConfidence
	Disposition FindingDisposition
	// Location is a bounded, control-escaped locator such as a field name or
	// byte offset. It never contains raw matched bytes.
	Location string
	// RedactedSnippet is the redacted evidence. It must never reconstruct
	// the match.
	RedactedSnippet string
	CreatedAt       time.Time
}

// Validate checks the finding's structural invariants.
func (f Finding) Validate() error {
	if !f.ID.Valid() {
		return fmt.Errorf("%w: finding id %q", ErrInvalidRecord, f.ID)
	}
	if !f.ChannelID.Valid() {
		return fmt.Errorf("%w: finding channel id %q", ErrInvalidRecord, f.ChannelID)
	}
	if f.Category == "" {
		return fmt.Errorf("%w: finding category must not be empty", ErrInvalidRecord)
	}
	if f.Rule == "" {
		return fmt.Errorf("%w: finding rule must not be empty", ErrInvalidRecord)
	}
	if !f.Confidence.Valid() {
		return fmt.Errorf("%w: finding confidence %q", ErrInvalidEnum, f.Confidence)
	}
	if !f.Disposition.Valid() {
		return fmt.Errorf("%w: finding disposition %q", ErrInvalidEnum, f.Disposition)
	}
	return nil
}

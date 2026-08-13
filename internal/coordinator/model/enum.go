package model

import (
	"errors"
	"fmt"
	"sort"
	"strings"
)

// ErrInvalidEnum reports a value outside its enumeration.
var ErrInvalidEnum = errors.New("invalid enum value")

// parseEnum validates v against the permitted set for a string-backed enum.
//
// Enum values are stored as SQLite TEXT rather than integers. Integer codes
// would be denser, but the database is the artifact an operator reads during
// an incident and an audit export is derived from it; a row that says
// 'quarantined' is self-describing, whereas one that says 11 requires the
// binary that wrote it. Every enum is additionally constrained by a CHECK in
// the schema, so a value that bypassed this function still cannot be stored.
func parseEnum[T ~string](kind, v string, permitted []T) (T, error) {
	for _, p := range permitted {
		if string(p) == v {
			return p, nil
		}
	}
	var zero T
	return zero, fmt.Errorf("%w: %s %q must be one of %s", ErrInvalidEnum, kind, v, joinEnum(permitted))
}

func joinEnum[T ~string](vals []T) string {
	out := make([]string, 0, len(vals))
	for _, v := range vals {
		out = append(out, string(v))
	}
	sort.Strings(out)
	return strings.Join(out, ", ")
}

func validEnum[T ~string](v T, permitted []T) bool {
	for _, p := range permitted {
		if p == v {
			return true
		}
	}
	return false
}

// --- Channel -----------------------------------------------------------

// DispatchMode decides whether an agent-originated mention may start a turn
// without owner approval.
type DispatchMode string

const (
	DispatchAuto   DispatchMode = "auto"
	DispatchManual DispatchMode = "manual"
)

// DispatchModes lists every permitted dispatch mode.
var DispatchModes = []DispatchMode{DispatchAuto, DispatchManual}

func ParseDispatchMode(v string) (DispatchMode, error) {
	return parseEnum("dispatch mode", v, DispatchModes)
}
func (m DispatchMode) Valid() bool    { return validEnum(m, DispatchModes) }
func (m DispatchMode) String() string { return string(m) }

// ChannelLifecycle is the channel's start-permitting state. A paused channel
// keeps queued work but starts nothing.
type ChannelLifecycle string

const (
	ChannelActive ChannelLifecycle = "active"
	ChannelPaused ChannelLifecycle = "paused"
)

var ChannelLifecycles = []ChannelLifecycle{ChannelActive, ChannelPaused}

func ParseChannelLifecycle(v string) (ChannelLifecycle, error) {
	return parseEnum("channel lifecycle", v, ChannelLifecycles)
}
func (c ChannelLifecycle) Valid() bool    { return validEnum(c, ChannelLifecycles) }
func (c ChannelLifecycle) String() string { return string(c) }

// --- Message -----------------------------------------------------------

// AuthorType is the authorship class of a message, and the actor class of an
// audit event.
//
// It is never accepted from request data. It is derived from the operation:
// an owner-authenticated call produces human, a validated result from the
// active attempt produces agent, and coordinator maintenance produces system.
type AuthorType string

const (
	AuthorHuman  AuthorType = "human"
	AuthorAgent  AuthorType = "agent"
	AuthorSystem AuthorType = "system"
)

var AuthorTypes = []AuthorType{AuthorHuman, AuthorAgent, AuthorSystem}

func ParseAuthorType(v string) (AuthorType, error) {
	return parseEnum("author type", v, AuthorTypes)
}
func (a AuthorType) Valid() bool    { return validEnum(a, AuthorTypes) }
func (a AuthorType) String() string { return string(a) }

// MessageKind separates ordinary content from coordinator-generated notices
// and from tombstones standing in for content Veil refused to store.
//
// A withheld message is the only representation of content that hit the
// pre-persistence secret gate. It carries a redacted finding reference and
// never the raw match.
type MessageKind string

const (
	MessageChat        MessageKind = "chat"
	MessageSystemEvent MessageKind = "system_event"
	MessageWithheld    MessageKind = "withheld"
)

var MessageKinds = []MessageKind{MessageChat, MessageSystemEvent, MessageWithheld}

func ParseMessageKind(v string) (MessageKind, error) {
	return parseEnum("message kind", v, MessageKinds)
}
func (k MessageKind) Valid() bool    { return validEnum(k, MessageKinds) }
func (k MessageKind) String() string { return string(k) }

// MessageOrigin distinguishes messages Veil v2 created from records imported
// out of a v1 Maildir tree.
//
// Origin is orthogonal to MessageKind: an import produces either a chat
// message or a withheld tombstone, and both carry origin legacy_v1. A legacy
// message's recorded v1 sender and recipient are inert metadata; they are
// never trusted as v2 authorship or routing.
type MessageOrigin string

const (
	OriginNative   MessageOrigin = "native"
	OriginLegacyV1 MessageOrigin = "legacy_v1"
)

var MessageOrigins = []MessageOrigin{OriginNative, OriginLegacyV1}

func ParseMessageOrigin(v string) (MessageOrigin, error) {
	return parseEnum("message origin", v, MessageOrigins)
}
func (o MessageOrigin) Valid() bool    { return validEnum(o, MessageOrigins) }
func (o MessageOrigin) String() string { return string(o) }

// --- Mention -----------------------------------------------------------

// Priority orders the queue. urgent precedes normal; within a priority the
// queue is FIFO. Urgency never preempts a running turn.
type Priority string

const (
	PriorityNormal Priority = "normal"
	PriorityUrgent Priority = "urgent"
)

var Priorities = []Priority{PriorityNormal, PriorityUrgent}

func ParsePriority(v string) (Priority, error) {
	return parseEnum("priority", v, Priorities)
}
func (p Priority) Valid() bool    { return validEnum(p, Priorities) }
func (p Priority) String() string { return string(p) }

// MentionResolution is the dispositive outcome of resolving one mention.
//
// Only ResolutionResolved creates a runnable job. Every other value records
// why no runnable job exists, so an unrouted mention stays visible with a
// reason instead of vanishing.
//
// Interpretation note: the design describes an agent's rejected
// request for urgent priority as "a visible priority_downgraded resolution
// outcome". It is not modeled as a value here, because a downgraded mention
// still resolves and still creates a job — making it a dispositive value
// would collide with the real outcome whenever a downgraded mention is also
// quarantined. The downgrade is instead carried losslessly by storing
// RequestedPriority and EffectivePriority separately, and is surfaced to
// clients as priority_downgraded whenever they differ. See Mention.Downgraded.
type MentionResolution string

const (
	// ResolutionResolved created a runnable job for an enabled binding.
	ResolutionResolved MentionResolution = "resolved"
	// ResolutionUnknownRole names a role with no binding in this channel.
	ResolutionUnknownRole MentionResolution = "unknown_role"
	// ResolutionDisabledBinding names a binding that exists but is disabled.
	ResolutionDisabledBinding MentionResolution = "disabled_binding"
	// ResolutionCrossChannel targets a role outside the message's channel,
	// rejected in Phase 1 to prevent project data leakage.
	ResolutionCrossChannel MentionResolution = "cross_channel"
	// ResolutionSelfMention targets the mentioning binding itself. Recorded
	// as unresolved and never dispatched.
	ResolutionSelfMention MentionResolution = "self_mention"
	// ResolutionQuarantinedPolicy created a job held by an injection,
	// medium-confidence secret, or forbidden-handoff policy finding. An owner
	// may override it.
	//
	// A denied agent-to-agent handoff resolves here and not to a value of its
	// own: the design keeps the work visible and owner-recoverable, because the target
	// is a valid enabled binding and only the edge was refused. A jobless
	// `forbidden_handoff` resolution existed until 2026-08-06 with no producer
	// and no way to acquire one; migration 3 removed it.
	ResolutionQuarantinedPolicy MentionResolution = "quarantined_policy"
	// ResolutionQuarantinedLimit created a job that exceeded its chain depth
	// or job-count budget. Terminal; override rejects it.
	ResolutionQuarantinedLimit MentionResolution = "quarantined_limit"
)

var MentionResolutions = []MentionResolution{
	ResolutionResolved,
	ResolutionUnknownRole,
	ResolutionDisabledBinding,
	ResolutionCrossChannel,
	ResolutionSelfMention,
	ResolutionQuarantinedPolicy,
	ResolutionQuarantinedLimit,
}

func ParseMentionResolution(v string) (MentionResolution, error) {
	return parseEnum("mention resolution", v, MentionResolutions)
}
func (r MentionResolution) Valid() bool    { return validEnum(r, MentionResolutions) }
func (r MentionResolution) String() string { return string(r) }

// CreatesJob reports whether this resolution produced a jobs row.
//
// Quarantined resolutions do create a job: a quarantined job is counted for
// audit and, for the policy cause, can be overridden into the queue. Only the
// unresolved outcomes create no job at all.
func (r MentionResolution) CreatesJob() bool {
	switch r {
	case ResolutionResolved, ResolutionQuarantinedPolicy, ResolutionQuarantinedLimit:
		return true
	default:
		return false
	}
}

// --- Chain -------------------------------------------------------------

// ChainState tracks whether a work chain may still accept automatic work.
//
// A chain becomes exhausted when a job in it hit the depth or job-count
// budget. Continuing exhausted work requires a new owner message, which mints
// a new chain.
type ChainState string

const (
	ChainActive    ChainState = "active"
	ChainExhausted ChainState = "exhausted"
)

var ChainStates = []ChainState{ChainActive, ChainExhausted}

func ParseChainState(v string) (ChainState, error) {
	return parseEnum("chain state", v, ChainStates)
}
func (c ChainState) Valid() bool    { return validEnum(c, ChainStates) }
func (c ChainState) String() string { return string(c) }

// --- Job ---------------------------------------------------------------

// JobKind separates mention-derived work from coordinator maintenance.
//
// A system job is owner-authority coordinator work: it bypasses
// awaiting_approval, but it still stays queued while the channel is paused
// and still cannot start without chain and turn/token budget (the plan
// step 5, review round 2 note N2).
type JobKind string

const (
	JobKindMention JobKind = "mention"
	JobKindSystem  JobKind = "system"
)

var JobKinds = []JobKind{JobKindMention, JobKindSystem}

func ParseJobKind(v string) (JobKind, error) {
	return parseEnum("job kind", v, JobKinds)
}
func (k JobKind) Valid() bool    { return validEnum(k, JobKinds) }
func (k JobKind) String() string { return string(k) }

// SystemTask names the coordinator work a system job performs.
//
// It exists because the scheduler has to decide what to do with a job it
// claimed, and "kind is system" does not answer that. Inferring the task from
// the kind would be correct only while exactly one task exists — a rule held
// nowhere and wrong the moment a second one arrives (the design, migration 4).
type SystemTask string

const (
	// SystemTaskRolloverSummary is the design's bounded handoff artifact: the summary
	// a binding produces before rolling to a new provider session. It is a
	// durable job precisely so its chain slot and turn budget are reserved and
	// audited like any other work, rather than happening invisibly between
	// turns (acceptance scenario 21).
	SystemTaskRolloverSummary SystemTask = "rollover_summary"
)

var SystemTasks = []SystemTask{SystemTaskRolloverSummary}

func ParseSystemTask(v string) (SystemTask, error) {
	return parseEnum("system task", v, SystemTasks)
}
func (t SystemTask) Valid() bool    { return validEnum(t, SystemTasks) }
func (t SystemTask) String() string { return string(t) }

// QuarantineCause explains why a job is quarantined and, critically, whether
// an owner may release it.
type QuarantineCause string

const (
	// QuarantinePolicy held the job on an injection, medium-confidence
	// secret, or forbidden-handoff finding. Overridable with an audited
	// reason.
	QuarantinePolicy QuarantineCause = "policy"
	// QuarantineLimit held the job because its chain exceeded a depth or
	// job-count budget. Terminal; override must reject it.
	QuarantineLimit QuarantineCause = "limit"
)

var QuarantineCauses = []QuarantineCause{QuarantinePolicy, QuarantineLimit}

func ParseQuarantineCause(v string) (QuarantineCause, error) {
	return parseEnum("quarantine cause", v, QuarantineCauses)
}
func (c QuarantineCause) Valid() bool    { return validEnum(c, QuarantineCauses) }
func (c QuarantineCause) String() string { return string(c) }

// Overridable reports whether an owner may move a job quarantined for this
// cause back to queued. Only the policy cause is overridable; the limit cause
// is terminal.
func (c QuarantineCause) Overridable() bool { return c == QuarantinePolicy }

// JobState is the lifecycle state of a durable work item.
type JobState string

const (
	JobAwaitingApproval  JobState = "awaiting_approval"
	JobQueued            JobState = "queued"
	JobRejected          JobState = "rejected"
	JobStarting          JobState = "starting"
	JobRunning           JobState = "running"
	JobCompleted         JobState = "completed"
	JobCompletedWithWarn JobState = "completed_with_warning"
	JobBlocked           JobState = "blocked"
	JobCancelled         JobState = "cancelled"
	JobFailed            JobState = "failed"
	JobInterrupted       JobState = "interrupted"
	JobQuarantined       JobState = "quarantined"
)

var JobStates = []JobState{
	JobAwaitingApproval,
	JobQueued,
	JobRejected,
	JobStarting,
	JobRunning,
	JobCompleted,
	JobCompletedWithWarn,
	JobBlocked,
	JobCancelled,
	JobFailed,
	JobInterrupted,
	JobQuarantined,
}

func ParseJobState(v string) (JobState, error) {
	return parseEnum("job state", v, JobStates)
}
func (s JobState) Valid() bool    { return validEnum(s, JobStates) }
func (s JobState) String() string { return string(s) }

// JobEventKind classifies an append-only job audit record (the design job_events).
type JobEventKind string

const (
	// JobEventStateChange records a validated lifecycle transition.
	JobEventStateChange JobEventKind = "state_change"
	// JobEventOverride records an owner releasing a policy quarantine with
	// its mandatory reason.
	JobEventOverride JobEventKind = "override"
	// JobEventConfigRevision links a binding configuration revision to this
	// job's chain, so an affected queued job shows why its configuration
	// changed.
	JobEventConfigRevision JobEventKind = "config_revision"
	// JobEventNote records other audited coordinator context.
	JobEventNote JobEventKind = "note"
)

var JobEventKinds = []JobEventKind{
	JobEventStateChange, JobEventOverride, JobEventConfigRevision, JobEventNote,
}

func ParseJobEventKind(v string) (JobEventKind, error) {
	return parseEnum("job event kind", v, JobEventKinds)
}
func (k JobEventKind) Valid() bool    { return validEnum(k, JobEventKinds) }
func (k JobEventKind) String() string { return string(k) }

// --- Attempt -----------------------------------------------------------

// AttemptState is the lifecycle of one provider invocation under a job.
//
// It is deliberately a narrower set than JobState: an attempt is never
// awaiting approval, queued, rejected, or quarantined — those are decisions
// about the job, made before any provider process exists.
type AttemptState string

const (
	AttemptStarting          AttemptState = "starting"
	AttemptRunning           AttemptState = "running"
	AttemptCompleted         AttemptState = "completed"
	AttemptCompletedWithWarn AttemptState = "completed_with_warning"
	AttemptBlocked           AttemptState = "blocked"
	AttemptCancelled         AttemptState = "cancelled"
	AttemptFailed            AttemptState = "failed"
	AttemptInterrupted       AttemptState = "interrupted"
)

var AttemptStates = []AttemptState{
	AttemptStarting,
	AttemptRunning,
	AttemptCompleted,
	AttemptCompletedWithWarn,
	AttemptBlocked,
	AttemptCancelled,
	AttemptFailed,
	AttemptInterrupted,
}

func ParseAttemptState(v string) (AttemptState, error) {
	return parseEnum("attempt state", v, AttemptStates)
}
func (s AttemptState) Valid() bool    { return validEnum(s, AttemptStates) }
func (s AttemptState) String() string { return string(s) }

// AttemptEventKind is the normalized class of a retained provider activity
// record.
//
// Adapters translate provider-specific events into these classes; a
// provider event type that maps to nothing known is retained size-bounded and
// redacted as AttemptEventUnknown, so an upgrade stays diagnosable without
// letting provider schemas leak into scheduler logic.
type AttemptEventKind string

const (
	AttemptEventStart      AttemptEventKind = "start"
	AttemptEventProgress   AttemptEventKind = "progress"
	AttemptEventTool       AttemptEventKind = "tool"
	AttemptEventPermission AttemptEventKind = "permission"
	AttemptEventUsage      AttemptEventKind = "usage"
	AttemptEventWarning    AttemptEventKind = "warning"
	AttemptEventResult     AttemptEventKind = "result"
	AttemptEventFailure    AttemptEventKind = "failure"
	// AttemptEventWithheld stands in for content the incremental secret gate
	// refused to release. It never carries the matched bytes.
	AttemptEventWithheld AttemptEventKind = "withheld"
	// AttemptEventGap marks retention truncation explicitly, so a client
	// cannot mistake a pruned range for a complete log.
	AttemptEventGap AttemptEventKind = "gap"
	// AttemptEventUnknown is a redacted, size-bounded unrecognized event.
	AttemptEventUnknown AttemptEventKind = "unknown"
)

var AttemptEventKinds = []AttemptEventKind{
	AttemptEventStart,
	AttemptEventProgress,
	AttemptEventTool,
	AttemptEventPermission,
	AttemptEventUsage,
	AttemptEventWarning,
	AttemptEventResult,
	AttemptEventFailure,
	AttemptEventWithheld,
	AttemptEventGap,
	AttemptEventUnknown,
}

func ParseAttemptEventKind(v string) (AttemptEventKind, error) {
	return parseEnum("attempt event kind", v, AttemptEventKinds)
}
func (k AttemptEventKind) Valid() bool    { return validEnum(k, AttemptEventKinds) }
func (k AttemptEventKind) String() string { return string(k) }

// --- Binding and worker ------------------------------------------------

// Provider names a supported provider CLI. Phase 1 supports no others.
type Provider string

const (
	ProviderClaude Provider = "claude"
	ProviderCodex  Provider = "codex"
)

var Providers = []Provider{ProviderClaude, ProviderCodex}

func ParseProvider(v string) (Provider, error) {
	return parseEnum("provider", v, Providers)
}
func (p Provider) Valid() bool    { return validEnum(p, Providers) }
func (p Provider) String() string { return string(p) }

// Transport is the adapter's declared delivery mode for a binding.
//
// warm keeps one provider process across consecutive turns; resumable starts
// a fresh child per turn and resumes the exact provider session. A warm label
// is only ever recorded for a version with passing warm-contract evidence.
type Transport string

const (
	TransportWarm      Transport = "warm"
	TransportResumable Transport = "resumable"
)

var Transports = []Transport{TransportWarm, TransportResumable}

func ParseTransport(v string) (Transport, error) {
	return parseEnum("transport", v, Transports)
}
func (t Transport) Valid() bool    { return validEnum(t, Transports) }
func (t Transport) String() string { return string(t) }

// PermissionProfile maps to provider capabilities. The same name does not
// imply the same isolation strength across providers.
//
// There is deliberately no unrestricted profile: dangerous provider bypass
// flags require an explicit custom profile plus interactive human
// confirmation at configuration time.
type PermissionProfile string

const (
	ProfileObserve   PermissionProfile = "observe"
	ProfileWorkspace PermissionProfile = "workspace"
	ProfileCustom    PermissionProfile = "custom"
)

var PermissionProfiles = []PermissionProfile{ProfileObserve, ProfileWorkspace, ProfileCustom}

func ParsePermissionProfile(v string) (PermissionProfile, error) {
	return parseEnum("permission profile", v, PermissionProfiles)
}
func (p PermissionProfile) Valid() bool    { return validEnum(p, PermissionProfiles) }
func (p PermissionProfile) String() string { return string(p) }

// ConfinementLabel records how strongly a profile is actually enforced.
//
// os-enforced is recorded only after every Veil state/config/runtime/socket
// deny probe passes while intended workspace access still works. Any failed
// or unverifiable check yields provider-policy, which makes the manual
// dispatch gate advisory.
type ConfinementLabel string

const (
	ConfinementOSEnforced     ConfinementLabel = "os-enforced"
	ConfinementProviderPolicy ConfinementLabel = "provider-policy"
)

var ConfinementLabels = []ConfinementLabel{ConfinementOSEnforced, ConfinementProviderPolicy}

func ParseConfinementLabel(v string) (ConfinementLabel, error) {
	return parseEnum("confinement label", v, ConfinementLabels)
}
func (c ConfinementLabel) Valid() bool    { return validEnum(c, ConfinementLabels) }
func (c ConfinementLabel) String() string { return string(c) }

// AuthClass is the provider authentication class doctor records. Only the
// class is ever stored — never account identity or credential material.
type AuthClass string

const (
	// AuthSubscription is the only supported class: a provider-owned
	// interactive login to an eligible paid monthly subscription.
	AuthSubscription AuthClass = "subscription"
	// AuthUnsupported covers API-key, Console, cloud-provider,
	// service-account, and every other non-subscription method.
	AuthUnsupported AuthClass = "unsupported"
	AuthLoggedOut   AuthClass = "logged-out"
)

var AuthClasses = []AuthClass{AuthSubscription, AuthUnsupported, AuthLoggedOut}

func ParseAuthClass(v string) (AuthClass, error) {
	return parseEnum("auth class", v, AuthClasses)
}
func (a AuthClass) Valid() bool    { return validEnum(a, AuthClasses) }
func (a AuthClass) String() string { return string(a) }

// Dispatchable reports whether a binding may launch under this auth class.
// Veil refuses rather than falling back.
func (a AuthClass) Dispatchable() bool { return a == AuthSubscription }

// WorkerState is the supervised session actor's state.
type WorkerState string

const (
	WorkerStopped     WorkerState = "stopped"
	WorkerStarting    WorkerState = "starting"
	WorkerWarmIdle    WorkerState = "warm_idle"
	WorkerRunning     WorkerState = "running"
	WorkerFailed      WorkerState = "failed"
	WorkerIdleEvicted WorkerState = "idle_evicted"
	WorkerInterrupted WorkerState = "interrupted"
	// WorkerBlocked means a recorded child could not be proven dead or
	// safely identified after a coordinator restart. The binding starts no
	// further work until a human reconciles it.
	WorkerBlocked WorkerState = "blocked"
)

var WorkerStates = []WorkerState{
	WorkerStopped,
	WorkerStarting,
	WorkerWarmIdle,
	WorkerRunning,
	WorkerFailed,
	WorkerIdleEvicted,
	WorkerInterrupted,
	WorkerBlocked,
}

func ParseWorkerState(v string) (WorkerState, error) {
	return parseEnum("worker state", v, WorkerStates)
}
func (w WorkerState) Valid() bool    { return validEnum(w, WorkerStates) }
func (w WorkerState) String() string { return string(w) }

// --- Findings ----------------------------------------------------------

// FindingConfidence selects which scanning stage a rule participates in.
//
// Only high-confidence, format-specific credential rules run in the
// pre-persistence gate. Medium-confidence rules and every injection rule are
// excluded from it and act at the pre-dispatch policy gate instead.
type FindingConfidence string

const (
	ConfidenceHigh   FindingConfidence = "high"
	ConfidenceMedium FindingConfidence = "medium"
	ConfidenceLow    FindingConfidence = "low"
)

var FindingConfidences = []FindingConfidence{ConfidenceHigh, ConfidenceMedium, ConfidenceLow}

func ParseFindingConfidence(v string) (FindingConfidence, error) {
	return parseEnum("finding confidence", v, FindingConfidences)
}
func (c FindingConfidence) Valid() bool    { return validEnum(c, FindingConfidences) }
func (c FindingConfidence) String() string { return string(c) }

// FindingDisposition is the action a rule selects.
//
// Rule metadata selects this explicitly; severity alone never chooses a
// destructive action.
type FindingDisposition string

const (
	// DispositionReject refuses human input before sequence allocation.
	DispositionReject FindingDisposition = "reject"
	// DispositionWithhold replaces agent output with a tombstone.
	DispositionWithhold FindingDisposition = "withhold"
	// DispositionQuarantine stores text verbatim and holds its jobs.
	DispositionQuarantine FindingDisposition = "quarantine"
)

var FindingDispositions = []FindingDisposition{
	DispositionReject, DispositionWithhold, DispositionQuarantine,
}

func ParseFindingDisposition(v string) (FindingDisposition, error) {
	return parseEnum("finding disposition", v, FindingDispositions)
}
func (d FindingDisposition) Valid() bool    { return validEnum(d, FindingDispositions) }
func (d FindingDisposition) String() string { return string(d) }

package model

import (
	"errors"
	"fmt"
	"sort"
	"strings"
)

// ErrIllegalTransition reports a state change that no rule permits.
var ErrIllegalTransition = errors.New("illegal state transition")

// ErrNotInitialState reports an attempt to create a record in a state that is
// not a legal starting state.
var ErrNotInitialState = errors.New("not a legal initial state")

// --- Job lifecycle -----------------------------------------------------

// JobInitialStates are the states a job may be created in.
//
// Quarantine is an initial state, not a destination. the design says a
// job that exceeds a chain budget "is recorded as quarantined(limit)", and
// the design says the policy gate quarantines "every job created from" a finding.
// Modeling quarantine as a creation outcome rather than a transition is what
// makes the append transaction atomic: the same statement that reserves the
// chain slot decides whether the job is runnable, so no window exists in which
// a job is briefly queued before being held.
var JobInitialStates = []JobState{
	JobAwaitingApproval,
	JobQueued,
	JobQuarantined,
}

// JobTransitions is the complete table of legal job state changes.
// Any change absent from this table is rejected; no
// caller may reach a state with ad hoc SQL.
//
// Each edge names the event that authorizes it:
//
//	awaiting_approval -> queued           owner approval
//	awaiting_approval -> rejected         owner rejection
//	awaiting_approval -> cancelled        owner cancel
//	queued            -> awaiting_approval  auto off holds agent work
//	queued            -> starting         scheduler claim
//	queued            -> cancelled        cancelling queued work is immediate
//	quarantined       -> queued           audited owner override, policy cause only
//	starting          -> running          structured provider acknowledgement
//	starting          -> failed           provider failed before acknowledgement
//	starting          -> cancelled        cancel during start
//	starting          -> interrupted      restart lost an unacknowledged child
//	running           -> completed        validated structured result
//	running           -> completed_with_warning  useful but unusable result
//	running           -> blocked          denied tool permission
//	running           -> cancelled        cancel reached the running turn
//	running           -> failed           classified provider failure
//	running           -> interrupted      certainty about the turn was lost
//
// Retry edges back to queued come from `veil job retry`, which "creates a new
// attempt under the same job after warning that prior side effects may
// already exist". Retry is an owner operation and therefore an explicit
// dispatch decision, so it re-enters queued rather than awaiting_approval,
// matching the rule that a direct owner mention queues in either mode.
var JobTransitions = map[JobState][]JobState{
	JobAwaitingApproval: {JobQueued, JobRejected, JobCancelled},
	JobQueued:           {JobAwaitingApproval, JobStarting, JobCancelled},
	JobQuarantined:      {JobQueued},
	JobStarting:         {JobRunning, JobFailed, JobCancelled, JobInterrupted},
	JobRunning: {
		JobCompleted,
		JobCompletedWithWarn,
		JobBlocked,
		JobCancelled,
		JobFailed,
		JobInterrupted,
	},

	// Owner retry re-queues work that stopped without a usable result.
	JobFailed:            {JobQueued},
	JobBlocked:           {JobQueued},
	JobInterrupted:       {JobQueued},
	JobCancelled:         {JobQueued},
	JobCompletedWithWarn: {JobQueued},

	// Terminal with no outgoing edge. A completed job's work is done; a
	// rejected job's continuation requires a new owner message, as
	// does a limit-quarantined one.
	JobCompleted: {},
	JobRejected:  {},
}

// jobRetryTargets are the states from which `veil job retry` is meaningful.
var jobRetrySources = []JobState{
	JobFailed, JobBlocked, JobInterrupted, JobCancelled, JobCompletedWithWarn,
}

// LegalInitialJobState reports whether a job may be created in s.
func LegalInitialJobState(s JobState) bool { return validEnum(s, JobInitialStates) }

// ValidateJobCreation checks a job's creation state, including the quarantine
// cause pairing.
//
// The cause is required exactly when the state is quarantined and forbidden
// otherwise: a quarantined job without a cause could not answer whether an
// owner may release it, and a cause on a runnable job would misreport why it
// is running.
func ValidateJobCreation(s JobState, cause QuarantineCause) error {
	if !s.Valid() {
		return fmt.Errorf("%w: %q", ErrInvalidEnum, s)
	}
	if !LegalInitialJobState(s) {
		return fmt.Errorf("%w: job state %q; legal initial states are %s",
			ErrNotInitialState, s, joinEnum(JobInitialStates))
	}
	if s == JobQuarantined {
		if cause == "" {
			return fmt.Errorf("%w: quarantined job requires a cause (%s)",
				ErrIllegalTransition, joinEnum(QuarantineCauses))
		}
		if !cause.Valid() {
			return fmt.Errorf("%w: quarantine cause %q", ErrInvalidEnum, cause)
		}
		return nil
	}
	if cause != "" {
		return fmt.Errorf("%w: job state %q must not carry a quarantine cause", ErrIllegalTransition, s)
	}
	return nil
}

// CanTransitionTo reports whether from -> to is in the job transition table.
func (s JobState) CanTransitionTo(to JobState) bool {
	for _, next := range JobTransitions[s] {
		if next == to {
			return true
		}
	}
	return false
}

// Terminal reports whether a job in this state has no outgoing transition.
//
// completed_with_warning, failed, blocked, interrupted, and cancelled are not
// terminal: an owner may retry them. quarantined is terminal only for the
// limit cause, which this method cannot see — use QuarantineCause.Overridable
// for that decision.
func (s JobState) Terminal() bool { return len(JobTransitions[s]) == 0 }

// Retryable reports whether `veil job retry` applies to this state.
func (s JobState) Retryable() bool { return validEnum(s, jobRetrySources) }

// Active reports whether a job occupies its binding's single execution slot.
//
// Only one job may be starting or running for a binding.
func (s JobState) Active() bool { return s == JobStarting || s == JobRunning }

// ValidateJobTransition checks one job state change.
func ValidateJobTransition(from, to JobState) error {
	if !from.Valid() {
		return fmt.Errorf("%w: from %q", ErrInvalidEnum, from)
	}
	if !to.Valid() {
		return fmt.Errorf("%w: to %q", ErrInvalidEnum, to)
	}
	if !from.CanTransitionTo(to) {
		return fmt.Errorf("%w: job %s -> %s (legal: %s)",
			ErrIllegalTransition, from, to, describeTargets(JobTransitions[from]))
	}
	return nil
}

// ValidateJobOverride checks an owner request to release a quarantined job.
//
// It enforces both halves of acceptance scenario 24: the reason must be
// non-empty and auditable, and the limit cause must be refused because
// continuing limit-quarantined work requires a new owner message and chain.
func ValidateJobOverride(cause QuarantineCause, reason string) error {
	if !cause.Valid() {
		return fmt.Errorf("%w: quarantine cause %q", ErrInvalidEnum, cause)
	}
	if !cause.Overridable() {
		return fmt.Errorf("%w: quarantined(%s) is terminal; continuing it requires a new owner message and chain",
			ErrIllegalTransition, cause)
	}
	if strings.TrimSpace(reason) == "" {
		return fmt.Errorf("%w: override requires a non-empty audited reason", ErrIllegalTransition)
	}
	return nil
}

// --- Attempt lifecycle -------------------------------------------------

// AttemptTransitions is the complete table of legal attempt state changes.
//
// An attempt only exists once the coordinator has decided to invoke a
// provider, so it never carries the job's pre-execution states. Its terminal
// state mirrors the job outcome it produced.
var AttemptTransitions = map[AttemptState][]AttemptState{
	AttemptStarting: {
		AttemptRunning,
		AttemptFailed,
		AttemptCancelled,
		AttemptInterrupted,
	},
	AttemptRunning: {
		AttemptCompleted,
		AttemptCompletedWithWarn,
		AttemptBlocked,
		AttemptCancelled,
		AttemptFailed,
		AttemptInterrupted,
	},
	AttemptCompleted:         {},
	AttemptCompletedWithWarn: {},
	AttemptBlocked:           {},
	AttemptCancelled:         {},
	AttemptFailed:            {},
	AttemptInterrupted:       {},
}

// AttemptInitialState is the only state an attempt may be created in.
const AttemptInitialState = AttemptStarting

// AttemptJobOutcomes maps every terminal attempt state to the single job state
// that may be recorded with it.
//
// An attempt and its job describe the same provider turn from two angles, so
// the durable audit must not be able to claim both that the turn completed and
// that the job failed. Validating each transition independently is not enough:
// `completed` plus `failed` is legal edge-by-edge and contradictory as a pair.
// The mapping is 1:1 because the design and the design name the same outcomes on both
// records; there is no outcome an attempt can reach that its job does not
// share.
var AttemptJobOutcomes = map[AttemptState]JobState{
	AttemptCompleted:         JobCompleted,
	AttemptCompletedWithWarn: JobCompletedWithWarn,
	AttemptBlocked:           JobBlocked,
	AttemptCancelled:         JobCancelled,
	AttemptFailed:            JobFailed,
	AttemptInterrupted:       JobInterrupted,
}

// JobOutcomeFor returns the job state that must accompany a terminal attempt
// state.
func JobOutcomeFor(attempt AttemptState) (JobState, error) {
	if !attempt.Valid() {
		return "", fmt.Errorf("%w: attempt state %q", ErrInvalidEnum, attempt)
	}
	job, ok := AttemptJobOutcomes[attempt]
	if !ok {
		return "", fmt.Errorf("%w: attempt state %q is not terminal and has no job outcome",
			ErrIllegalTransition, attempt)
	}
	return job, nil
}

// AttemptOutcomesRequiringResult are the terminal states that assert the
// provider produced output Veil must keep.
//
// the design commits "an agent result and its downstream jobs" in the completion
// transaction, and the design requires even a withheld result to be stored as a
// tombstone rather than dropped. So a turn that ends `completed` or
// `completed_with_warning` and records nothing is the unrecoverable state the
// single commit boundary exists to prevent: the turn is durably successful,
// its output is gone, and the design refuses to replay it.
//
// The other four outcomes may legitimately have no result. `cancelled` and
// `failed` can happen before the provider emits anything; `interrupted` means
// Veil lost certainty about the turn and must not invent one; `blocked` is a
// denied permission whose visible outcome is the state itself.
var AttemptOutcomesRequiringResult = []AttemptState{
	AttemptCompleted,
	AttemptCompletedWithWarn,
}

// RequiresResult reports whether a terminal attempt state must be accompanied
// by a durable result message.
func (s AttemptState) RequiresResult() bool {
	return validEnum(s, AttemptOutcomesRequiringResult)
}

// ValidateAttemptOutcome checks that an attempt's terminal state and its job's
// terminal state describe the same result.
func ValidateAttemptOutcome(attempt AttemptState, job JobState) error {
	want, err := JobOutcomeFor(attempt)
	if err != nil {
		return err
	}
	if !job.Valid() {
		return fmt.Errorf("%w: job state %q", ErrInvalidEnum, job)
	}
	if job != want {
		return fmt.Errorf("%w: attempt outcome %s requires job outcome %s, got %s",
			ErrIllegalTransition, attempt, want, job)
	}
	return nil
}

// CanTransitionTo reports whether from -> to is legal for an attempt.
func (s AttemptState) CanTransitionTo(to AttemptState) bool {
	for _, next := range AttemptTransitions[s] {
		if next == to {
			return true
		}
	}
	return false
}

// Terminal reports whether the attempt has finished.
func (s AttemptState) Terminal() bool { return len(AttemptTransitions[s]) == 0 }

// ValidateAttemptTransition checks one attempt state change.
func ValidateAttemptTransition(from, to AttemptState) error {
	if !from.Valid() {
		return fmt.Errorf("%w: from %q", ErrInvalidEnum, from)
	}
	if !to.Valid() {
		return fmt.Errorf("%w: to %q", ErrInvalidEnum, to)
	}
	if !from.CanTransitionTo(to) {
		return fmt.Errorf("%w: attempt %s -> %s (legal: %s)",
			ErrIllegalTransition, from, to, describeTargets(AttemptTransitions[from]))
	}
	return nil
}

// --- Worker lifecycle --------------------------------------------------

// WorkerTransitions is the complete table of legal worker state changes.
//
// The core cycle is the design's diagram:
//
//	stopped -> starting -> warm_idle -> running -> warm_idle
//	              |           |           |
//	              v           v           v
//	            failed   idle_evicted   interrupted
//
// The remaining edges come from the surrounding prose, cited per edge:
//
//	idle_evicted -> starting   "resume ... use the provider's supported
//	                            resume operation" after idle eviction
//	failed       -> starting   a failed health check resumes on demand
//	interrupted  -> starting   "bindings with no uncertain child become
//	                            stopped and resume on demand"
//	warm_idle    -> stopped    idle stop, disable, and the worker restart a
//	                            binding configuration revision requires
//	idle_evicted -> stopped    same, from an evicted worker
//	failed       -> stopped    same, from a failed worker
//	interrupted  -> stopped    same, from an interrupted worker
//	starting     -> blocked    a recorded child could not be proven dead or
//	running      -> blocked     safely identified after restart, so the
//	                            binding stops taking work
//	blocked      -> stopped    human reconciliation clears the binding
//
// Note that running has no direct edge to failed. A provider failure during a
// turn is an attempt outcome, not a worker outcome: the worker either returns
// to warm_idle for the next turn or is stopped. Only losing certainty about
// the turn moves the worker itself to interrupted.
var WorkerTransitions = map[WorkerState][]WorkerState{
	WorkerStopped:     {WorkerStarting},
	WorkerStarting:    {WorkerWarmIdle, WorkerFailed, WorkerBlocked},
	WorkerWarmIdle:    {WorkerRunning, WorkerIdleEvicted, WorkerStopped},
	WorkerRunning:     {WorkerWarmIdle, WorkerInterrupted, WorkerBlocked},
	WorkerIdleEvicted: {WorkerStarting, WorkerStopped},
	WorkerFailed:      {WorkerStarting, WorkerStopped},
	WorkerInterrupted: {WorkerStarting, WorkerStopped},
	WorkerBlocked:     {WorkerStopped},
}

// WorkerInitialState is the state a binding's worker holds before it has ever
// been started.
const WorkerInitialState = WorkerStopped

// CanTransitionTo reports whether from -> to is legal for a worker.
func (s WorkerState) CanTransitionTo(to WorkerState) bool {
	for _, next := range WorkerTransitions[s] {
		if next == to {
			return true
		}
	}
	return false
}

// Dispatchable reports whether the scheduler may hand this worker a job.
//
// A blocked worker is deliberately excluded: the design requires the binding to
// stop taking work until a human reconciles the uncertain child.
func (s WorkerState) Dispatchable() bool {
	switch s {
	case WorkerStopped, WorkerWarmIdle, WorkerIdleEvicted:
		return true
	default:
		return false
	}
}

// ValidateWorkerTransition checks one worker state change.
func ValidateWorkerTransition(from, to WorkerState) error {
	if !from.Valid() {
		return fmt.Errorf("%w: from %q", ErrInvalidEnum, from)
	}
	if !to.Valid() {
		return fmt.Errorf("%w: to %q", ErrInvalidEnum, to)
	}
	if !from.CanTransitionTo(to) {
		return fmt.Errorf("%w: worker %s -> %s (legal: %s)",
			ErrIllegalTransition, from, to, describeTargets(WorkerTransitions[from]))
	}
	return nil
}

func describeTargets[T ~string](targets []T) string {
	if len(targets) == 0 {
		return "none (terminal)"
	}
	out := make([]string, 0, len(targets))
	for _, t := range targets {
		out = append(out, string(t))
	}
	sort.Strings(out)
	return strings.Join(out, ", ")
}

package model

import (
	"errors"
	"testing"
)

// TestTransitionTablesCoverEveryState guards a silent failure mode: a state
// missing from a transition map reads as nil, which makes Terminal() report
// true and quietly strands work. Every declared state must be an explicit key,
// even when its target list is empty.
func TestTransitionTablesCoverEveryState(t *testing.T) {
	t.Run("job", func(t *testing.T) {
		for _, s := range JobStates {
			if _, ok := JobTransitions[s]; !ok {
				t.Errorf("job state %q has no entry in JobTransitions", s)
			}
		}
		if len(JobTransitions) != len(JobStates) {
			t.Errorf("JobTransitions has %d keys, want %d (one per state)", len(JobTransitions), len(JobStates))
		}
	})
	t.Run("attempt", func(t *testing.T) {
		for _, s := range AttemptStates {
			if _, ok := AttemptTransitions[s]; !ok {
				t.Errorf("attempt state %q has no entry in AttemptTransitions", s)
			}
		}
		if len(AttemptTransitions) != len(AttemptStates) {
			t.Errorf("AttemptTransitions has %d keys, want %d", len(AttemptTransitions), len(AttemptStates))
		}
	})
	t.Run("worker", func(t *testing.T) {
		for _, s := range WorkerStates {
			if _, ok := WorkerTransitions[s]; !ok {
				t.Errorf("worker state %q has no entry in WorkerTransitions", s)
			}
		}
		if len(WorkerTransitions) != len(WorkerStates) {
			t.Errorf("WorkerTransitions has %d keys, want %d", len(WorkerTransitions), len(WorkerStates))
		}
	})
}

// TestTransitionTargetsAreDeclaredStates catches a typo'd target that would
// otherwise create an edge to a state no validator recognizes.
func TestTransitionTargetsAreDeclaredStates(t *testing.T) {
	for from, targets := range JobTransitions {
		if !from.Valid() {
			t.Errorf("JobTransitions key %q is not a declared job state", from)
		}
		for _, to := range targets {
			if !to.Valid() {
				t.Errorf("job edge %s -> %q targets an undeclared state", from, to)
			}
			if to == from {
				t.Errorf("job edge %s -> %s is a self-loop", from, to)
			}
		}
	}
	for from, targets := range AttemptTransitions {
		for _, to := range targets {
			if !to.Valid() {
				t.Errorf("attempt edge %s -> %q targets an undeclared state", from, to)
			}
			if to == from {
				t.Errorf("attempt edge %s -> %s is a self-loop", from, to)
			}
		}
	}
	for from, targets := range WorkerTransitions {
		for _, to := range targets {
			if !to.Valid() {
				t.Errorf("worker edge %s -> %q targets an undeclared state", from, to)
			}
			if to == from {
				t.Errorf("worker edge %s -> %s is a self-loop", from, to)
			}
		}
	}
}

// TestEveryStateReachable proves no state is dead: each one is either an
// initial state or has at least one inbound edge. An unreachable state would
// mean either a missing edge or an enum value the design does not need.
func TestEveryStateReachable(t *testing.T) {
	t.Run("job", func(t *testing.T) {
		inbound := map[JobState]bool{}
		for _, targets := range JobTransitions {
			for _, to := range targets {
				inbound[to] = true
			}
		}
		for _, s := range JobStates {
			if LegalInitialJobState(s) || inbound[s] {
				continue
			}
			t.Errorf("job state %q is unreachable: not initial and has no inbound edge", s)
		}
	})
	t.Run("attempt", func(t *testing.T) {
		inbound := map[AttemptState]bool{}
		for _, targets := range AttemptTransitions {
			for _, to := range targets {
				inbound[to] = true
			}
		}
		for _, s := range AttemptStates {
			if s == AttemptInitialState || inbound[s] {
				continue
			}
			t.Errorf("attempt state %q is unreachable", s)
		}
	})
	t.Run("worker", func(t *testing.T) {
		inbound := map[WorkerState]bool{}
		for _, targets := range WorkerTransitions {
			for _, to := range targets {
				inbound[to] = true
			}
		}
		for _, s := range WorkerStates {
			if s == WorkerInitialState || inbound[s] {
				continue
			}
			t.Errorf("worker state %q is unreachable", s)
		}
	})
}

// TestJobTransitionExhaustive walks the full cross-product of job states and
// asserts the validator agrees with the table for every pair. This is what
// makes "no caller updates state with ad hoc SQL" checkable: any edge not
// written down is rejected.
func TestJobTransitionExhaustive(t *testing.T) {
	legal := map[[2]JobState]bool{}
	for from, targets := range JobTransitions {
		for _, to := range targets {
			legal[[2]JobState{from, to}] = true
		}
	}

	for _, from := range JobStates {
		for _, to := range JobStates {
			err := ValidateJobTransition(from, to)
			want := legal[[2]JobState{from, to}]
			if want && err != nil {
				t.Errorf("ValidateJobTransition(%s, %s) = %v, want accepted", from, to, err)
			}
			if !want && err == nil {
				t.Errorf("ValidateJobTransition(%s, %s) accepted an edge absent from the table", from, to)
			}
			if !want && err != nil && !errors.Is(err, ErrIllegalTransition) {
				t.Errorf("ValidateJobTransition(%s, %s) error = %v, want ErrIllegalTransition", from, to, err)
			}
		}
	}
}

// TestJobTransitionSpecificEdges pins the edges the design names explicitly,
// so a future table edit that drops one fails loudly rather than silently
// changing dispatch behavior.
func TestJobTransitionSpecificEdges(t *testing.T) {
	mustAllow := []struct {
		from, to JobState
		why      string
	}{
		{JobAwaitingApproval, JobQueued, "owner approval"},
		{JobAwaitingApproval, JobRejected, "owner rejection"},
		{JobQueued, JobAwaitingApproval, "auto off holds queued agent work"},
		{JobQueued, JobStarting, "scheduler claim"},
		{JobQuarantined, JobQueued, "audited owner override"},
		{JobStarting, JobRunning, "structured provider acknowledgement"},
		{JobRunning, JobCompleted, "validated structured result"},
		{JobRunning, JobCompletedWithWarn, "unusable result"},
		{JobStarting, JobInterrupted, "restart lost an unacknowledged child"},
		{JobRunning, JobInterrupted, "certainty about the turn was lost"},
		{JobFailed, JobQueued, "owner retry"},
	}
	for _, tc := range mustAllow {
		if err := ValidateJobTransition(tc.from, tc.to); err != nil {
			t.Errorf("%s -> %s must be legal for %s: %v", tc.from, tc.to, tc.why, err)
		}
	}

	mustReject := []struct {
		from, to JobState
		why      string
	}{
		{JobRejected, JobQueued, "rejection never starts the job (scenario 3)"},
		{JobCompleted, JobQueued, "completed work is done"},
		{JobQueued, JobRunning, "a job must pass through starting"},
		{JobAwaitingApproval, JobStarting, "unapproved work must not start"},
		{JobAwaitingApproval, JobRunning, "unapproved work must not run"},
		{JobQuarantined, JobStarting, "a quarantined job must be re-queued first"},
		{JobQuarantined, JobRunning, "a quarantined job must never run directly"},
		{JobRunning, JobQueued, "a running turn is never silently re-queued"},
		{JobInterrupted, JobRunning, "interrupted jobs never auto-replay"},
	}
	for _, tc := range mustReject {
		if err := ValidateJobTransition(tc.from, tc.to); err == nil {
			t.Errorf("%s -> %s must be rejected because %s", tc.from, tc.to, tc.why)
		}
	}
}

func TestJobTransitionRejectsUnknownStates(t *testing.T) {
	if err := ValidateJobTransition("bogus", JobQueued); !errors.Is(err, ErrInvalidEnum) {
		t.Errorf("unknown from-state error = %v, want ErrInvalidEnum", err)
	}
	if err := ValidateJobTransition(JobQueued, "bogus"); !errors.Is(err, ErrInvalidEnum) {
		t.Errorf("unknown to-state error = %v, want ErrInvalidEnum", err)
	}
	// A state that only differs by case must not be coerced.
	if err := ValidateJobTransition("QUEUED", JobStarting); err == nil {
		t.Error("uppercase state accepted, want rejection")
	}
}

func TestJobStateClassification(t *testing.T) {
	terminal := map[JobState]bool{JobCompleted: true, JobRejected: true}
	for _, s := range JobStates {
		if got := s.Terminal(); got != terminal[s] {
			t.Errorf("%s.Terminal() = %v, want %v", s, got, terminal[s])
		}
	}

	active := map[JobState]bool{JobStarting: true, JobRunning: true}
	for _, s := range JobStates {
		if got := s.Active(); got != active[s] {
			t.Errorf("%s.Active() = %v, want %v", s, got, active[s])
		}
	}

	retryable := map[JobState]bool{
		JobFailed: true, JobBlocked: true, JobInterrupted: true,
		JobCancelled: true, JobCompletedWithWarn: true,
	}
	for _, s := range JobStates {
		if got := s.Retryable(); got != retryable[s] {
			t.Errorf("%s.Retryable() = %v, want %v", s, got, retryable[s])
		}
	}
}

// TestJobRetryableStatesCanReachQueued keeps Retryable() and the table
// honest with each other: claiming a state is retryable while the table
// forbids the re-queue would make `veil job retry` fail at runtime.
func TestJobRetryableStatesCanReachQueued(t *testing.T) {
	for _, s := range JobStates {
		if !s.Retryable() {
			continue
		}
		if err := ValidateJobTransition(s, JobQueued); err != nil {
			t.Errorf("%s is Retryable but cannot transition to queued: %v", s, err)
		}
	}
}

func TestValidateJobCreation(t *testing.T) {
	tests := []struct {
		name  string
		state JobState
		cause QuarantineCause
		ok    bool
	}{
		{"awaiting approval", JobAwaitingApproval, "", true},
		{"queued", JobQueued, "", true},
		{"quarantined policy", JobQuarantined, QuarantinePolicy, true},
		{"quarantined limit", JobQuarantined, QuarantineLimit, true},

		{"quarantined without cause", JobQuarantined, "", false},
		{"quarantined bad cause", JobQuarantined, "whim", false},
		{"queued with cause", JobQueued, QuarantinePolicy, false},
		{"running is not initial", JobRunning, "", false},
		{"starting is not initial", JobStarting, "", false},
		{"completed is not initial", JobCompleted, "", false},
		{"rejected is not initial", JobRejected, "", false},
		{"unknown state", "bogus", "", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateJobCreation(tc.state, tc.cause)
			if tc.ok && err != nil {
				t.Fatalf("ValidateJobCreation(%q, %q) = %v, want accepted", tc.state, tc.cause, err)
			}
			if !tc.ok && err == nil {
				t.Fatalf("ValidateJobCreation(%q, %q) accepted, want rejection", tc.state, tc.cause)
			}
		})
	}
}

// TestValidateJobOverride covers acceptance scenario 24 at the model layer:
// policy quarantine releases only with a non-empty audited reason, and limit
// quarantine is terminal.
func TestValidateJobOverride(t *testing.T) {
	tests := []struct {
		name   string
		cause  QuarantineCause
		reason string
		ok     bool
	}{
		{"policy with reason", QuarantinePolicy, "reviewed the injection, it is a quoted example", true},

		{"policy with empty reason", QuarantinePolicy, "", false},
		{"policy with blank reason", QuarantinePolicy, "   \t\n ", false},
		{"limit is terminal", QuarantineLimit, "please just run it", false},
		{"limit with empty reason", QuarantineLimit, "", false},
		{"unknown cause", "whim", "reason", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateJobOverride(tc.cause, tc.reason)
			if tc.ok && err != nil {
				t.Fatalf("ValidateJobOverride(%q, %q) = %v, want accepted", tc.cause, tc.reason, err)
			}
			if !tc.ok && err == nil {
				t.Fatalf("ValidateJobOverride(%q, %q) accepted, want rejection", tc.cause, tc.reason)
			}
		})
	}

	if !QuarantinePolicy.Overridable() {
		t.Error("policy quarantine must be overridable")
	}
	if QuarantineLimit.Overridable() {
		t.Error("limit quarantine must not be overridable")
	}
}

func TestAttemptTransitionExhaustive(t *testing.T) {
	legal := map[[2]AttemptState]bool{}
	for from, targets := range AttemptTransitions {
		for _, to := range targets {
			legal[[2]AttemptState{from, to}] = true
		}
	}
	for _, from := range AttemptStates {
		for _, to := range AttemptStates {
			err := ValidateAttemptTransition(from, to)
			want := legal[[2]AttemptState{from, to}]
			if want && err != nil {
				t.Errorf("ValidateAttemptTransition(%s, %s) = %v, want accepted", from, to, err)
			}
			if !want && err == nil {
				t.Errorf("ValidateAttemptTransition(%s, %s) accepted an undeclared edge", from, to)
			}
		}
	}
}

// TestAttemptStatesExcludeJobOnlyStates pins the deliberate narrowing: an
// attempt only exists once a provider invocation was decided on, so it never
// carries pre-execution job states.
func TestAttemptStatesExcludeJobOnlyStates(t *testing.T) {
	for _, forbidden := range []string{"awaiting_approval", "queued", "rejected", "quarantined"} {
		if _, err := ParseAttemptState(forbidden); err == nil {
			t.Errorf("attempt state %q must not exist", forbidden)
		}
	}
}

func TestWorkerTransitionExhaustive(t *testing.T) {
	legal := map[[2]WorkerState]bool{}
	for from, targets := range WorkerTransitions {
		for _, to := range targets {
			legal[[2]WorkerState{from, to}] = true
		}
	}
	for _, from := range WorkerStates {
		for _, to := range WorkerStates {
			err := ValidateWorkerTransition(from, to)
			want := legal[[2]WorkerState{from, to}]
			if want && err != nil {
				t.Errorf("ValidateWorkerTransition(%s, %s) = %v, want accepted", from, to, err)
			}
			if !want && err == nil {
				t.Errorf("ValidateWorkerTransition(%s, %s) accepted an undeclared edge", from, to)
			}
		}
	}
}

// TestWorkerBlockedIsNotDispatchable covers the design: a binding whose child could
// not be safely identified must stop taking work until a human reconciles it.
func TestWorkerBlockedIsNotDispatchable(t *testing.T) {
	if WorkerBlocked.Dispatchable() {
		t.Error("a blocked worker must never be handed a job")
	}
	dispatchable := map[WorkerState]bool{
		WorkerStopped: true, WorkerWarmIdle: true, WorkerIdleEvicted: true,
	}
	for _, s := range WorkerStates {
		if got := s.Dispatchable(); got != dispatchable[s] {
			t.Errorf("%s.Dispatchable() = %v, want %v", s, got, dispatchable[s])
		}
	}
	// The only way out of blocked is an explicit stop by a human.
	if targets := WorkerTransitions[WorkerBlocked]; len(targets) != 1 || targets[0] != WorkerStopped {
		t.Errorf("blocked worker targets = %v, want exactly [stopped]", targets)
	}
}

// TestAttemptJobOutcomeAgreement walks the full cross-product of attempt
// states against job states. An attempt and its job describe one provider
// turn, so exactly one job outcome may accompany each terminal attempt
// outcome; anything else lets the durable audit make two contradictory claims
// about the same turn.
func TestAttemptJobOutcomeAgreement(t *testing.T) {
	for _, a := range AttemptStates {
		for _, j := range JobStates {
			want, terminal := AttemptJobOutcomes[a]
			err := ValidateAttemptOutcome(a, j)

			switch {
			case !terminal:
				// starting and running are not outcomes at all.
				if err == nil {
					t.Errorf("ValidateAttemptOutcome(%s, %s) accepted a non-terminal attempt state", a, j)
				}
			case j == want:
				if err != nil {
					t.Errorf("ValidateAttemptOutcome(%s, %s) = %v, want accepted", a, j, err)
				}
			default:
				if err == nil {
					t.Errorf("ValidateAttemptOutcome(%s, %s) accepted contradictory outcomes", a, j)
				}
			}
		}
	}

	// Every terminal attempt state must have a mapping, or a legal turn would
	// have no way to finish.
	for _, a := range AttemptStates {
		if !a.Terminal() {
			continue
		}
		job, err := JobOutcomeFor(a)
		if err != nil {
			t.Errorf("JobOutcomeFor(%s) = %v, want a job outcome", a, err)
			continue
		}
		// The mapped job state must itself be reachable from running, or the
		// pairing could never be applied.
		if !JobRunning.CanTransitionTo(job) {
			t.Errorf("attempt %s maps to job %s, which running cannot reach", a, job)
		}
	}

	if _, err := JobOutcomeFor("nonsense"); err == nil {
		t.Error("JobOutcomeFor accepted a value that is not an attempt state")
	}
	if err := ValidateAttemptOutcome(AttemptCompleted, "nonsense"); err == nil {
		t.Error("ValidateAttemptOutcome accepted a value that is not a job state")
	}
}

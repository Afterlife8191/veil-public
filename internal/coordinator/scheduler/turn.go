package scheduler

import (
	"context"
	"errors"
	"fmt"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/provider"
	"github.com/Afterlife8191/veil-public/internal/coordinator/store"
)

// Step is the outcome of one RunOnce.
type Step struct {
	// Ran reports that a job was claimed and driven to a terminal state.
	Ran bool
	// Claim is the store's claim outcome, including why work was withheld when
	// nothing ran.
	Claim store.Claim
	// Job is the claimed job as it stood at claim time.
	Job model.Job
	// Attempt is the provider invocation, empty when the turn never reached one.
	Attempt model.JobAttempt
	// Outcome is the job's terminal state.
	Outcome model.JobState
}

// RunOnce claims at most one job for a binding and drives it to a terminal
// state.
//
// It is synchronous and complete: when it returns with Ran true, the job has an
// outcome, its result is committed, and the binding's execution slot is free.
// That is what lets a test express "run the queued work" without waiting on a
// goroutine, and it is the only entry point the background loop uses.
//
// Everything that decides whether work may run happens inside ClaimNextJob's
// transaction. By the time this function has a job, the questions of priority,
// pause, budget, approval, and the single active slot are already answered and
// cannot change underneath it.
func (s *Scheduler) RunOnce(ctx context.Context, bindingID model.ID) (Step, error) {
	claim, err := s.opts.Store.ClaimNextJob(ctx, bindingID)
	if err != nil {
		return Step{}, err
	}
	if !claim.Claimed {
		return Step{Claim: claim}, nil
	}

	step := Step{Ran: true, Claim: claim, Job: claim.Job}
	state, attempt, err := s.execute(ctx, claim.Job)
	step.Attempt = attempt
	step.Outcome = state
	if err != nil {
		return step, err
	}
	s.notify(claim.Job.ChannelID)
	return step, nil
}

// execute drives one claimed job from starting to a terminal state.
func (s *Scheduler) execute(ctx context.Context, job model.Job) (model.JobState, model.JobAttempt, error) {
	prepared, err := s.prepare(ctx, job)
	if err != nil {
		// The job holds the binding's only execution slot and has no attempt to
		// complete. Leaving it in starting would stop the binding permanently,
		// so the preparation failure becomes the job's outcome.
		return s.abandon(ctx, job, fmt.Sprintf("could not prepare the turn: %v", err))
	}

	bw, err := s.ensureWorker(ctx, prepared)
	if err != nil {
		return s.abandon(ctx, job, fmt.Sprintf("could not start the provider worker: %v", err))
	}

	attempt, _, err := s.opts.Store.StartAttempt(ctx, store.StartAttemptRequest{
		JobID:             job.ID,
		ConfigRevisionID:  prepared.revision.ID,
		ProviderVersion:   bw.version,
		Transport:         bw.worker.Transport(),
		ProviderSessionID: bw.worker.SessionID(),
		Process:           bw.worker.Process(),
	})
	if err != nil {
		return s.abandon(ctx, job, fmt.Sprintf("could not record the attempt: %v", err))
	}

	// the design step 5: the job reaches running on structured provider
	// acknowledgement. With a resumable transport the worker is already
	// established by the time StartAttempt returns, so the acknowledgement is
	// immediate; a warm transport that must hand the prompt to a live stream
	// acknowledges at the same point for the same reason — the turn is
	// underway and the process identity is recorded.
	s.toWorkerState(ctx, job.BindingID, model.WorkerRunning)
	if err := s.opts.Store.AcknowledgeAttempt(ctx, attempt.ID, bw.worker.Process()); err != nil {
		return s.failAttempt(ctx, attempt, "provider acknowledgement could not be recorded: "+err.Error())
	}

	turnCtx, cancel := context.WithCancel(ctx)
	if s.opts.Limits.TurnWallClock > 0 {
		turnCtx, cancel = context.WithTimeout(ctx, s.opts.Limits.TurnWallClock)
	}
	s.trackTurn(job.ID, &inflight{
		bindingID: job.BindingID, attemptID: attempt.ID,
		cancel: cancel, worker: bw.worker, adapter: bw.adapter,
	})

	result, turnErr := bw.adapter.SendTurn(turnCtx, bw.worker, provider.TurnRequest{
		JobID:        job.ID,
		AttemptID:    attempt.ID,
		ChainID:      job.ChainID,
		DeliveryID:   attempt.DeliveryID,
		Envelope:     prepared.envelope,
		OutputSchema: provider.FinalOutputSchema,
	})

	cancel()
	s.untrackTurn(job.ID)
	s.toWorkerState(ctx, job.BindingID, model.WorkerWarmIdle)

	if turnErr != nil {
		// The adapter never produced a result. Whether the provider did
		// anything is exactly what Veil no longer knows, and the design refuses to
		// resolve that by replaying: the attempt is interrupted, not failed,
		// when the turn was cut short rather than classified.
		if errors.Is(turnErr, context.Canceled) || errors.Is(turnErr, context.DeadlineExceeded) {
			return s.completeInterrupted(ctx, attempt, "the turn was interrupted: "+turnErr.Error())
		}
		return s.failAttempt(ctx, attempt, "the provider turn failed: "+turnErr.Error())
	}
	if err := result.Validate(); err != nil {
		// An adapter that contradicts itself is a defect in the adapter, not a
		// provider failure, and the safe reading of an incoherent result is
		// that Veil does not know what happened.
		return s.completeInterrupted(ctx, attempt,
			"the provider adapter returned an incoherent result: "+err.Error())
	}

	state, err := s.commit(ctx, job, prepared, attempt, result)
	if err != nil {
		return state, attempt, err
	}

	// the design: a pending configuration revision activates once the running attempt
	// finishes, and the worker restarts under it. Doing this after the commit
	// rather than before the next claim is what makes acceptance scenario 25
	// hold — the attempt that was running kept its recorded revision, and every
	// not-yet-started job will use the new one.
	s.activatePendingConfig(ctx, job.BindingID)
	return state, attempt, nil
}

// abandon records a job that never reached a provider.
func (s *Scheduler) abandon(ctx context.Context, job model.Job, reason string) (model.JobState, model.JobAttempt, error) {
	s.toWorkerState(ctx, job.BindingID, model.WorkerWarmIdle)
	if _, err := s.opts.Store.FailJob(ctx, job.ID, reason); err != nil {
		return "", model.JobAttempt{}, fmt.Errorf("scheduler: %s; and the failure could not be recorded: %w",
			reason, err)
	}
	s.log.Warn("scheduler: job abandoned before its turn", "job", job.ID, "reason", reason)
	s.notify(job.ChannelID)
	return model.JobFailed, model.JobAttempt{}, nil
}

// failAttempt records a classified provider failure.
func (s *Scheduler) failAttempt(ctx context.Context, attempt model.JobAttempt, reason string) (model.JobState, model.JobAttempt, error) {
	_, _, err := s.opts.Store.CompleteAttempt(ctx, store.CompleteAttemptRequest{
		AttemptID:    attempt.ID,
		AttemptState: model.AttemptFailed,
		JobState:     model.JobFailed,
		Reason:       reason,
	})
	if err != nil {
		return "", attempt, fmt.Errorf("scheduler: %s; and the failure could not be recorded: %w", reason, err)
	}
	s.notify(attempt.ChannelID)
	return model.JobFailed, attempt, nil
}

// completeInterrupted records a turn Veil lost certainty about.
func (s *Scheduler) completeInterrupted(ctx context.Context, attempt model.JobAttempt, reason string) (model.JobState, model.JobAttempt, error) {
	_, _, err := s.opts.Store.CompleteAttempt(ctx, store.CompleteAttemptRequest{
		AttemptID:    attempt.ID,
		AttemptState: model.AttemptInterrupted,
		JobState:     model.JobInterrupted,
		Reason:       reason,
	})
	if err != nil {
		return "", attempt, fmt.Errorf("scheduler: %s; and the interruption could not be recorded: %w", reason, err)
	}
	s.notify(attempt.ChannelID)
	return model.JobInterrupted, attempt, nil
}

func (s *Scheduler) trackTurn(jobID model.ID, t *inflight) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.active[jobID] = t
	s.byBinding[t.bindingID] = t
}

func (s *Scheduler) untrackTurn(jobID model.ID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if t, ok := s.active[jobID]; ok {
		delete(s.byBinding, t.bindingID)
	}
	delete(s.active, jobID)
}

// activatePendingConfig applies a revision that waited for the running attempt.
func (s *Scheduler) activatePendingConfig(ctx context.Context, bindingID model.ID) {
	rev, activated, err := s.opts.Store.ActivatePendingConfig(ctx, bindingID)
	if err != nil {
		s.log.Warn("scheduler: activate pending configuration", "binding", bindingID, "error", err)
		return
	}
	if !activated {
		return
	}
	// The cached worker is running under the superseded revision, so it is
	// stopped rather than reused. the design requires the worker to restart on a
	// configuration change; keeping it would apply the old model, tools, or
	// permission profile to the next turn.
	s.retireWorker(ctx, bindingID)
	s.log.Info("scheduler: binding configuration activated",
		"binding", bindingID, "revision", rev.Revision)
}

// retireWorker stops and forgets a binding's cached worker.
//
// The provider session is not touched: the design keeps the session ID across worker
// eviction, and a restart that dropped it would silently start the next turn in
// a new conversation.
func (s *Scheduler) retireWorker(ctx context.Context, bindingID model.ID) {
	s.mu.Lock()
	bw, ok := s.workers[bindingID]
	delete(s.workers, bindingID)
	s.mu.Unlock()
	if !ok {
		return
	}
	if err := bw.adapter.StopWorker(ctx, bw.worker); err != nil {
		s.log.Warn("scheduler: stop worker", "binding", bindingID, "error", err)
	}
	s.toWorkerState(ctx, bindingID, model.WorkerStopped)
}

// toWorkerState walks the binding's worker to a target state.
//
// The path is computed from model.WorkerTransitions rather than written out per
// call site, so the legal routes live in one place and a caller cannot invent an
// edge the model forbids. A transition that cannot be reached is logged rather
// than failed: the worker state is reported state for `veil status`, and a turn
// that otherwise succeeded must not be discarded because a status field could
// not be updated.
func (s *Scheduler) toWorkerState(ctx context.Context, bindingID model.ID, target model.WorkerState) {
	binding, err := s.opts.Store.Binding(ctx, bindingID)
	if err != nil {
		s.log.Warn("scheduler: read binding for worker state", "binding", bindingID, "error", err)
		return
	}
	path, ok := workerPath(binding.WorkerState, target)
	if !ok {
		s.log.Warn("scheduler: no worker transition path",
			"binding", bindingID, "from", binding.WorkerState, "to", target)
		return
	}
	for _, next := range path {
		if err := s.opts.Store.SetWorkerState(ctx, bindingID, next); err != nil {
			s.log.Warn("scheduler: set worker state",
				"binding", bindingID, "to", next, "error", err)
			return
		}
	}
}

// workerPath is a breadth-first shortest route through the worker transition
// table.
func workerPath(from, to model.WorkerState) ([]model.WorkerState, bool) {
	if from == to {
		return nil, true
	}
	prev := map[model.WorkerState]model.WorkerState{from: ""}
	queue := []model.WorkerState{from}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, next := range model.WorkerTransitions[cur] {
			if _, seen := prev[next]; seen {
				continue
			}
			prev[next] = cur
			if next == to {
				var path []model.WorkerState
				for at := to; at != from; at = prev[at] {
					path = append([]model.WorkerState{at}, path...)
				}
				return path, true
			}
			queue = append(queue, next)
		}
	}
	return nil, false
}

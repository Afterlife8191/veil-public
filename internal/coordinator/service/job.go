package service

import (
	"context"
	"fmt"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// Dispatcher is the scheduler as the use-case layer needs it.
//
// It is an interface here rather than a concrete dependency for one reason
// worth stating: the plan puts service and scheduler side by side, and the
// coupling that matters runs the other way — the scheduler reads the store, and
// the service tells it when something might have become runnable. Two methods
// are all that crosses, so naming them keeps the direction visible and lets the
// service be tested without a scheduler at all.
//
// A nil Dispatcher is legal and means no execution: jobs are created and sit
// queued, which is exactly what the coordinator did before the scheduler and what a
// read-only tool still wants.
type Dispatcher interface {
	// Wake asks the scheduler to look for work on a binding.
	Wake(bindingID model.ID)
	// CancelJob interrupts a running turn, reporting whether one was in flight.
	CancelJob(ctx context.Context, jobID model.ID) (bool, error)
}

// JobResult is the outcome of an owner job action.
type JobResult struct {
	Job model.Job
	// Interrupted reports that a running provider turn was signalled. The job
	// is still running when this is true: the turn's own completion records the
	// outcome, so a client that wants the final state watches for it rather
	// than reading this job back immediately.
	Interrupted bool
}

// Job returns one job by ID.
func (c *Coordinator) Job(ctx context.Context, id model.ID) (model.Job, error) {
	return c.store.Job(ctx, id)
}

// ApproveJob moves a job awaiting approval into the queue.
func (c *Coordinator) ApproveJob(ctx context.Context, id model.ID, key model.IdempotencyKey) (JobResult, bool, error) {
	return c.dispatchAfter(c.store.ApproveJob(ctx, id, key))
}

// RejectJob refuses a job awaiting approval. Rejection is terminal.
func (c *Coordinator) RejectJob(ctx context.Context, id model.ID, key model.IdempotencyKey) (JobResult, bool, error) {
	job, replayed, err := c.store.RejectJob(ctx, id, key)
	return JobResult{Job: job}, replayed, err
}

// RetryJob re-queues a job that stopped without a usable result.
func (c *Coordinator) RetryJob(ctx context.Context, id model.ID, key model.IdempotencyKey) (JobResult, bool, error) {
	return c.dispatchAfter(c.store.RetryJob(ctx, id, key))
}

// OverrideJob releases a policy-quarantined job into the queue.
//
// Acceptance scenario 24: it succeeds only with a non-empty audited reason, and
// it must refuse a limit-quarantined job, whose continuation requires a new
// owner message and chain. Both rules live in the model, so this layer adds
// only the dispatch that follows a successful release.
func (c *Coordinator) OverrideJob(
	ctx context.Context, id model.ID, reason string, key model.IdempotencyKey,
) (JobResult, bool, error) {
	return c.dispatchAfter(c.store.OverrideJob(ctx, id, reason, key))
}

// CancelJob cancels a job, interrupting its turn if one is in flight.
//
// The order is deliberate: the store commits first, the provider is signalled
// second. Signalling first would leave a window in which the turn is stopping
// and nothing durable says why — and if the coordinator died in that window,
// the audit trail would show a turn that ended for no recorded reason.
func (c *Coordinator) CancelJob(ctx context.Context, id model.ID, key model.IdempotencyKey) (JobResult, bool, error) {
	out, replayed, err := c.store.CancelJob(ctx, id, key)
	if err != nil {
		return JobResult{}, false, err
	}
	result := JobResult{Job: out.Job}
	if !out.Requested {
		c.Notify(out.Job.ChannelID)
		return result, replayed, nil
	}
	if c.dispatcher == nil {
		// The job is running and nothing can stop it. Saying so is better than
		// reporting a cancellation that will never happen.
		return result, replayed, fmt.Errorf(
			"%w: job %s is %s and this coordinator has no scheduler to interrupt it",
			ErrUnavailable, id, out.Job.State)
	}
	interrupted, err := c.dispatcher.CancelJob(ctx, id)
	if err != nil {
		return result, replayed, err
	}
	result.Interrupted = interrupted
	c.Notify(out.Job.ChannelID)
	return result, replayed, nil
}

// dispatchAfter wakes a job's binding once a transition made it runnable.
func (c *Coordinator) dispatchAfter(job model.Job, replayed bool, err error) (JobResult, bool, error) {
	if err != nil {
		return JobResult{}, false, err
	}
	// A replay performed no work, so there is nothing new to run. Waking anyway
	// would be harmless, and not waking is the honest description of what
	// happened.
	if !replayed && job.State == model.JobQueued {
		c.wake(job.BindingID)
	}
	c.Notify(job.ChannelID)
	return JobResult{Job: job}, replayed, nil
}

// wake signals the scheduler, if there is one.
func (c *Coordinator) wake(bindingID model.ID) {
	if c.dispatcher != nil && bindingID != "" {
		c.dispatcher.Wake(bindingID)
	}
}

// wakeJobs signals every binding an append created runnable work for.
func (c *Coordinator) wakeJobs(jobs []model.Job) {
	for _, j := range jobs {
		if j.State == model.JobQueued {
			c.wake(j.BindingID)
		}
	}
}

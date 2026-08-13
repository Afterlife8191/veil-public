package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// transitionRequest describes one validated job state change.
type transitionRequest struct {
	JobID model.ID
	// From is the state the caller believes the job is in. It is part of the
	// UPDATE predicate, which makes every transition a compare-and-set: a job
	// that moved since the caller read it is refused rather than overwritten.
	From       model.JobState
	To         model.JobState
	ActorType  model.AuthorType
	ActorID    model.ID
	Reason     string
	DetailJSON string
	// EventKind defaults to state_change.
	EventKind model.JobEventKind
}

// transitionJob validates and applies one job state change with its audit
// event, inside the caller's transaction.
//
// This is the only path that changes jobs.state. Routing every change through
// the model's transition table is what makes "no caller updates state with ad
// hoc SQL" an enforced property rather than a convention.
func transitionJob(tx *sql.Tx, now time.Time, req transitionRequest) error {
	if err := model.ValidateJobTransition(req.From, req.To); err != nil {
		return err
	}

	ts := formatTime(now)

	// A job entering queued gets a fresh ticket so retry does not jump an old
	// job ahead of work submitted while it was failing.
	var queueSeq any
	if req.To == model.JobQueued {
		v, err := nextCounter(tx, counterQueueSeq)
		if err != nil {
			return err
		}
		queueSeq = v
	}

	// Only two shapes are needed. Entering queued additionally takes a ticket
	// and clears any quarantine cause — and queued is the only state
	// reachable from quarantined (see JobTransitions), so no separate
	// "leaving quarantine" case can exist.
	var (
		res sql.Result
		err error
	)
	if req.To == model.JobQueued {
		res, err = tx.Exec(`UPDATE jobs SET state = ?, queue_seq = ?, quarantine_cause = NULL,
			updated_at = ? WHERE id = ? AND state = ?`,
			req.To, queueSeq, ts, req.JobID, req.From)
	} else {
		res, err = tx.Exec(`UPDATE jobs SET state = ?, updated_at = ?
			WHERE id = ? AND state = ?`,
			req.To, ts, req.JobID, req.From)
	}
	if err != nil {
		return fmt.Errorf("%w: transition job %s %s -> %s: %w", ErrStore, req.JobID, req.From, req.To, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("%w: transition job: %w", ErrStore, err)
	}
	if n == 0 {
		// Either the job does not exist or it is no longer in From. Both mean
		// the caller's view is stale and the change must not be forced.
		return fmt.Errorf("%w: job %s is not in state %s", ErrConflict, req.JobID, req.From)
	}

	kind := req.EventKind
	if kind == "" {
		kind = model.JobEventStateChange
	}
	return appendJobEvent(tx, ts, model.JobEvent{
		JobID:      req.JobID,
		Kind:       kind,
		FromState:  req.From,
		ToState:    req.To,
		ActorType:  req.ActorType,
		ActorID:    req.ActorID,
		Reason:     req.Reason,
		DetailJSON: req.DetailJSON,
	})
}

// appendJobEvent writes one append-only audit record for a job.
func appendJobEvent(tx *sql.Tx, ts string, e model.JobEvent) error {
	var seq int64
	if err := tx.QueryRow(
		`SELECT COALESCE(MAX(seq), 0) + 1 FROM job_events WHERE job_id = ?`, e.JobID,
	).Scan(&seq); err != nil {
		return fmt.Errorf("%w: allocate job event seq: %w", ErrStore, err)
	}
	e.ID = model.NewID()
	e.Seq = seq
	if e.ActorType == "" {
		e.ActorType = model.AuthorSystem
	}
	if err := e.Validate(); err != nil {
		return err
	}
	_, err := tx.Exec(`INSERT INTO job_events
		(id,job_id,seq,kind,from_state,to_state,actor_type,actor_id,reason,detail_json,created_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?)`,
		e.ID, e.JobID, e.Seq, e.Kind,
		nullString(e.FromState), nullString(e.ToState),
		e.ActorType, nullString(e.ActorID), e.Reason, e.DetailJSON, ts)
	if err != nil {
		return fmt.Errorf("%w: append job event: %w", ErrStore, err)
	}
	return nil
}

const jobColumns = `id,channel_id,binding_id,kind,chain_id,handoff_depth,
	origin_mention_id,system_task,state,quarantine_cause,priority,queue_seq,created_at,updated_at`

func scanJob(row interface{ Scan(...any) error }) (model.Job, error) {
	var (
		j                    model.Job
		mention, task, cause sql.NullString
		queueSeq             sql.NullInt64
		createdAt, updated   string
	)
	err := row.Scan(&j.ID, &j.ChannelID, &j.BindingID, &j.Kind, &j.ChainID, &j.HandoffDepth,
		&mention, &task, &j.State, &cause, &j.Priority, &queueSeq, &createdAt, &updated)
	if err != nil {
		return model.Job{}, err
	}
	j.OriginMentionID = scanString[model.ID](mention)
	j.SystemTask = scanString[model.SystemTask](task)
	j.QuarantineCause = scanString[model.QuarantineCause](cause)
	j.QueueSeq = queueSeq.Int64
	if j.CreatedAt, err = parseTime(createdAt); err != nil {
		return model.Job{}, err
	}
	if j.UpdatedAt, err = parseTime(updated); err != nil {
		return model.Job{}, err
	}
	return j, nil
}

// Job returns a job by ID.
func (s *Store) Job(ctx context.Context, id model.ID) (model.Job, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+jobColumns+` FROM jobs WHERE id = ?`, id)
	j, err := scanJob(row)
	if errors.Is(err, sql.ErrNoRows) {
		return model.Job{}, fmt.Errorf("%w: job %s", ErrNotFound, id)
	}
	if err != nil {
		return model.Job{}, fmt.Errorf("%w: read job: %w", ErrStore, err)
	}
	return j, nil
}

func jobInTx(tx *sql.Tx, id model.ID) (model.Job, error) {
	row := tx.QueryRow(`SELECT `+jobColumns+` FROM jobs WHERE id = ?`, id)
	j, err := scanJob(row)
	if errors.Is(err, sql.ErrNoRows) {
		return model.Job{}, fmt.Errorf("%w: job %s", ErrNotFound, id)
	}
	if err != nil {
		return model.Job{}, fmt.Errorf("%w: read job: %w", ErrStore, err)
	}
	return j, nil
}

// ListJobs returns a channel's jobs, optionally filtered by state.
func (s *Store) ListJobs(ctx context.Context, channelID model.ID, state model.JobState) ([]model.Job, error) {
	query := `SELECT ` + jobColumns + ` FROM jobs WHERE channel_id = ?`
	args := []any{channelID}
	if state != "" {
		query += ` AND state = ?`
		args = append(args, state)
	}
	query += ` ORDER BY created_at, id`

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("%w: list jobs: %w", ErrStore, err)
	}
	defer rows.Close()
	var out []model.Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, fmt.Errorf("%w: scan job: %w", ErrStore, err)
		}
		out = append(out, j)
	}
	return out, rows.Err()
}

// --- Owner lifecycle actions -------------------------------------------

// jobActionRequest is what an owner job action is fingerprinted on.
//
// The lifecycle actions take arguments rather than a request struct, so this
// names the same thing for the reuse check in tx.go: an idempotency key belongs
// to one action on one job, and `override` additionally to the reason that
// audits it. Reusing a key across two jobs is the mistake worth catching — it
// would otherwise report the first job's outcome for the second.
type jobActionRequest struct {
	JobID  model.ID `json:"job_id"`
	Reason string   `json:"reason"`
}

// ApproveJob moves a job awaiting approval into the queue.
func (s *Store) ApproveJob(ctx context.Context, id model.ID, key model.IdempotencyKey) (model.Job, bool, error) {
	return s.ownerTransition(ctx, "job.approve", key, id, model.JobAwaitingApproval, model.JobQueued, "")
}

// RejectJob refuses a job awaiting approval. Rejection is terminal: the design
// requires a new owner message to continue the work.
func (s *Store) RejectJob(ctx context.Context, id model.ID, key model.IdempotencyKey) (model.Job, bool, error) {
	return s.ownerTransition(ctx, "job.reject", key, id, model.JobAwaitingApproval, model.JobRejected, "")
}

// CancelResult is the outcome of an owner cancellation.
type CancelResult struct {
	Job model.Job
	// Requested reports that the job was already starting or running, so this
	// call recorded the owner's request rather than the outcome. The turn's own
	// completion records the outcome.
	Requested bool
}

// CancelJob cancels a job, or records the request when a turn is already in
// flight.
//
// Cancelling queued or approval-waiting work is immediate: nothing is running,
// so the transition is the whole of it.
//
// A starting or running job is different, and the difference is not a
// nicety. Moving it straight to cancelled would leave the in-flight attempt
// unable to complete — CompleteAttempt commits the attempt's outcome and the
// job's together precisely so the two cannot contradict each other, and it
// would find the job already moved. The attempt would then sit in `running`
// with nothing able to finish it, which is the one state that occupies a
// binding's execution slot forever.
//
// So the durable effect here is an audited record that the owner asked, and the
// caller's next step is to signal the provider. the design's interrupt, grace period,
// and process-group termination happen there; the turn ends cancelled and
// commits that outcome itself. The record still makes this a durable-replay
// operation with a real effect, so a retried request replays rather than
// signalling twice.
func (s *Store) CancelJob(ctx context.Context, id model.ID, key model.IdempotencyKey) (CancelResult, bool, error) {
	return idempotent(ctx, s, "job.cancel", key, jobActionRequest{JobID: id}, func(tx *sql.Tx) (CancelResult, error) {
		j, err := jobInTx(tx, id)
		if err != nil {
			return CancelResult{}, err
		}
		if j.State.Active() {
			if err := appendJobEvent(tx, formatTime(s.now()), model.JobEvent{
				JobID:     id,
				Kind:      model.JobEventNote,
				ActorType: model.AuthorHuman,
				Reason:    "owner requested cancellation while the turn was in flight",
			}); err != nil {
				return CancelResult{}, err
			}
			return CancelResult{Job: j, Requested: true}, nil
		}
		if err := transitionJob(tx, s.now(), transitionRequest{
			JobID:     id,
			From:      j.State,
			To:        model.JobCancelled,
			ActorType: model.AuthorHuman,
			Reason:    "cancelled by owner",
		}); err != nil {
			return CancelResult{}, err
		}
		out, err := jobInTx(tx, id)
		return CancelResult{Job: out}, err
	})
}

// RetryJob re-queues a job that stopped without a usable result.
//
// the design: retry creates a new attempt under the same job after warning that
// prior side effects may already exist. Retry is an owner operation and
// therefore an explicit dispatch decision, so it re-enters queued rather than
// awaiting_approval.
func (s *Store) RetryJob(ctx context.Context, id model.ID, key model.IdempotencyKey) (model.Job, bool, error) {
	return idempotent(ctx, s, "job.retry", key, jobActionRequest{JobID: id}, func(tx *sql.Tx) (model.Job, error) {
		j, err := jobInTx(tx, id)
		if err != nil {
			return model.Job{}, err
		}
		if !j.State.Retryable() {
			return model.Job{}, fmt.Errorf("%w: job %s is in state %s, which cannot be retried",
				ErrConflict, id, j.State)
		}
		if err := transitionJob(tx, s.now(), transitionRequest{
			JobID:     id,
			From:      j.State,
			To:        model.JobQueued,
			ActorType: model.AuthorHuman,
			Reason:    "retried by owner",
		}); err != nil {
			return model.Job{}, err
		}
		return jobInTx(tx, id)
	})
}

// OverrideJob releases a policy-quarantined job into the queue.
//
// Acceptance scenario 24: this succeeds only with a non-empty audited reason,
// and it must refuse a limit-quarantined job, whose continuation requires a
// new owner message and chain. Both rules live in the model so the API, CLI,
// and any future caller get the same answer.
func (s *Store) OverrideJob(
	ctx context.Context, id model.ID, reason string, key model.IdempotencyKey,
) (model.Job, bool, error) {
	return idempotent(ctx, s, "job.override", key, jobActionRequest{JobID: id, Reason: reason}, func(tx *sql.Tx) (model.Job, error) {
		j, err := jobInTx(tx, id)
		if err != nil {
			return model.Job{}, err
		}
		if j.State != model.JobQuarantined {
			return model.Job{}, fmt.Errorf("%w: job %s is %s, not quarantined", ErrConflict, id, j.State)
		}
		if err := model.ValidateJobOverride(j.QuarantineCause, reason); err != nil {
			return model.Job{}, err
		}
		if err := transitionJob(tx, s.now(), transitionRequest{
			JobID:     id,
			From:      model.JobQuarantined,
			To:        model.JobQueued,
			ActorType: model.AuthorHuman,
			Reason:    reason,
			EventKind: model.JobEventOverride,
		}); err != nil {
			return model.Job{}, err
		}
		return jobInTx(tx, id)
	})
}

// FailJob records a job that could not be started.
//
// It exists for the window between a claim and an attempt: the scheduler has
// moved a job to starting and then failed to build its prompt, resolve its
// configuration, or launch its worker. There is no attempt to complete, and the
// job cannot be left in starting — that state occupies the binding's only
// execution slot, so a job stranded there stops the binding forever.
//
// It refuses when a live attempt exists. Once an attempt is running,
// CompleteAttempt is the only correct path: it is what keeps the attempt's
// outcome and the job's from contradicting each other (the design, model
// ValidateAttemptOutcome), and a second writer here could record a failed job
// against an attempt that went on to succeed.
func (s *Store) FailJob(ctx context.Context, jobID model.ID, reason string) (model.Job, error) {
	var out model.Job
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		job, err := jobInTx(tx, jobID)
		if err != nil {
			return err
		}
		var live int
		if err := tx.QueryRow(`SELECT COUNT(*) FROM job_attempts
			WHERE job_id = ? AND state IN ('starting','running')`, jobID).Scan(&live); err != nil {
			return fmt.Errorf("%w: check live attempts: %w", ErrStore, err)
		}
		if live > 0 {
			return fmt.Errorf(
				"%w: job %s has a live attempt; complete the attempt instead", ErrConflict, jobID)
		}
		if err := transitionJob(tx, s.now(), transitionRequest{
			JobID:     jobID,
			From:      job.State,
			To:        model.JobFailed,
			ActorType: model.AuthorSystem,
			Reason:    reason,
		}); err != nil {
			return err
		}
		out, err = jobInTx(tx, jobID)
		return err
	})
	return out, err
}

func (s *Store) ownerTransition(
	ctx context.Context, op string, key model.IdempotencyKey,
	id model.ID, from, to model.JobState, reason string,
) (model.Job, bool, error) {
	return idempotent(ctx, s, op, key, jobActionRequest{JobID: id, Reason: reason}, func(tx *sql.Tx) (model.Job, error) {
		if err := transitionJob(tx, s.now(), transitionRequest{
			JobID:     id,
			From:      from,
			To:        to,
			ActorType: model.AuthorHuman,
			Reason:    reason,
		}); err != nil {
			return model.Job{}, err
		}
		return jobInTx(tx, id)
	})
}

// --- Scheduler claim ---------------------------------------------------

// DeferReason names why a binding with queued work started none of it.
//
// It exists so the scheduler can say something true to an operator. Without it
// a claim that returns nothing is indistinguishable from an empty queue, and
// the three states an operator most needs to tell apart — paused, throttled,
// and waiting on a blocked worker — all look like idleness. The scheduler turns
// these into visible channel events; the store only decides which one is true,
// because only the store can decide it in the same transaction as the claim.
type DeferReason string

const (
	// DeferNone means nothing was withheld: either a job was claimed or the
	// binding had no queued work at all.
	DeferNone DeferReason = ""
	// DeferBindingBusy means the binding's single execution slot is occupied.
	// Urgency never preempts a running turn.
	DeferBindingBusy DeferReason = "binding_busy"
	// DeferChannelPaused means pause is preventing all new starts without
	// cancelling running work.
	DeferChannelPaused DeferReason = "channel_paused"
	// DeferWorkerUnavailable means the binding's worker is in a state that may
	// not take work — most importantly blocked, where the design requires the
	// binding to stop taking work until a human reconciles an uncertain child.
	DeferWorkerUnavailable DeferReason = "worker_unavailable"
	// DeferBudget means the channel's hourly turn or token budget is spent.
	// It throttles rather than quarantining: the window rolls, and the
	// held job starts when there is room.
	DeferBudget DeferReason = "budget"
	// DeferBindingDisabled means the binding was disabled while work sat in
	// its queue. The jobs keep their order and start if it is re-enabled.
	DeferBindingDisabled DeferReason = "binding_disabled"
)

// Claim is the outcome of one scheduler claim attempt.
type Claim struct {
	// Job is the claimed job, valid only when Claimed is true.
	Job     model.Job
	Claimed bool
	// Queued is how many jobs are waiting for this binding, whether or not one
	// was claimed. It is what `veil status` reports as queue depth.
	Queued int
	// Deferred names why queued work was held back. It is DeferNone when a job
	// was claimed or when Queued is zero.
	Deferred DeferReason
	// Budget is the channel's measured usage at claim time. It is populated
	// whenever the budget was consulted, so a caller can report how close a
	// throttled channel is to recovering.
	Budget model.Budget
}

// ClaimNextJob atomically selects and claims the next runnable job for a
// binding, moving it from queued to starting.
//
// This is acceptance scenario 16: two scheduler workers racing one queued job
// must start it at most once. Two independent mechanisms guarantee that, and
// both are load-bearing:
//
// 1. The UPDATE carries `AND state = 'queued'`, so the claim is a
// compare-and-set. A worker whose selected row was already claimed
// updates zero rows and simply looks for the next one.
// 2. The partial unique index jobs_one_active_per_binding makes a second
// starting/running row for the same binding impossible, so even a claim
// that passed the CAS cannot produce two active jobs.
//
// Selection order is stable: urgent before normal, FIFO by queue ticket within
// a priority. Urgency never preempts a running turn — a binding that is
// already busy yields no claim at all.
//
// Every gate below runs inside the claim transaction, and the budget gate is
// the reason that is not merely tidy. Two bindings in one channel evaluating
// the same hourly budget outside the transaction would both see room and both
// start, spending a budget of one twice. Checking it here makes the last slot
// a thing exactly one claim can take.
func (s *Store) ClaimNextJob(ctx context.Context, bindingID model.ID) (Claim, error) {
	var out Claim
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		binding, err := bindingInTx(tx, bindingID)
		if err != nil {
			return err
		}
		ch, err := lockChannel(tx, binding.ChannelID)
		if err != nil {
			return err
		}

		if err := tx.QueryRow(
			`SELECT COUNT(*) FROM jobs WHERE binding_id = ? AND state = 'queued'`, bindingID,
		).Scan(&out.Queued); err != nil {
			return fmt.Errorf("%w: count queued jobs: %w", ErrStore, err)
		}

		// A binding already running or starting a job has no free slot. This is
		// checked before the empty-queue shortcut because "busy" is a state an
		// operator wants reported even with nothing else waiting.
		var active int
		if err := tx.QueryRow(
			`SELECT COUNT(*) FROM jobs WHERE binding_id = ? AND state IN ('starting','running')`,
			bindingID,
		).Scan(&active); err != nil {
			return fmt.Errorf("%w: check binding slot: %w", ErrStore, err)
		}
		if active > 0 {
			out.Deferred = DeferBindingBusy
			return nil
		}
		if out.Queued == 0 {
			return nil
		}

		switch {
		case ch.Lifecycle != model.ChannelActive:
			out.Deferred = DeferChannelPaused
			return nil
		case !binding.Enabled:
			out.Deferred = DeferBindingDisabled
			return nil
		case !binding.WorkerState.Dispatchable():
			out.Deferred = DeferWorkerUnavailable
			return nil
		}

		out.Budget, err = budgetInTx(tx, ch, s.now())
		if err != nil {
			return err
		}
		if out.Budget.Exhausted() {
			out.Deferred = DeferBudget
			return nil
		}

		for {
			var id model.ID
			err := tx.QueryRow(`
				SELECT j.id FROM jobs j
				WHERE j.binding_id = ? AND j.state = 'queued'
				ORDER BY CASE j.priority WHEN 'urgent' THEN 0 ELSE 1 END, j.queue_seq
				LIMIT 1`, bindingID).Scan(&id)
			if errors.Is(err, sql.ErrNoRows) {
				return nil
			}
			if err != nil {
				return fmt.Errorf("%w: select queued job: %w", ErrStore, err)
			}

			cerr := transitionJob(tx, s.now(), transitionRequest{
				JobID:     id,
				From:      model.JobQueued,
				To:        model.JobStarting,
				ActorType: model.AuthorSystem,
				Reason:    "claimed by scheduler",
			})
			if errors.Is(cerr, ErrConflict) {
				// Lost the race for this row; try the next candidate.
				continue
			}
			if cerr != nil {
				return cerr
			}
			j, jerr := jobInTx(tx, id)
			if jerr != nil {
				return jerr
			}
			out.Job, out.Claimed = j, true
			return nil
		}
	})
	if err != nil {
		return Claim{}, err
	}
	return out, nil
}

// --- Budget ------------------------------------------------------------

// ChannelBudget reports a channel's usage inside the rolling hourly window.
//
// It is exported for `veil status` and for the service layer's pre-flight
// checks. The scheduler does not use it: a claim must consult the budget inside
// its own transaction, and a value read beforehand is already stale.
func (s *Store) ChannelBudget(ctx context.Context, channelID model.ID) (model.Budget, error) {
	var out model.Budget
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		ch, err := lockChannel(tx, channelID)
		if err != nil {
			return err
		}
		out, err = budgetInTx(tx, ch, s.now())
		return err
	})
	return out, err
}

// budgetInTx measures a channel's hourly usage.
//
// Turns are counted from two places, and the second is what makes the count a
// reservation rather than a report. An attempt row appears when the supervisor
// starts the provider, which is after the claim; a job sitting in `starting`
// with no attempt yet is a turn Veil has already committed to. Counting only
// attempts would let every binding in a channel claim simultaneously against
// the same remaining slot and discover the overspend afterwards.
//
// Tokens can only be counted from finished attempts — see model.Budget for why
// that makes the token budget a stop rule rather than a reservation.
func budgetInTx(tx *sql.Tx, ch model.Channel, now time.Time) (model.Budget, error) {
	out := model.Budget{
		TurnLimit:  ch.Limits.HourlyTurnBudget,
		TokenLimit: ch.Limits.HourlyTokenBudget,
	}
	// An unbudgeted channel is not measured. The query is not expensive, but
	// running it would make every claim in the common configuration pay for a
	// number nothing reads.
	if out.TurnLimit == 0 && out.TokenLimit == 0 {
		return out, nil
	}

	cutoff := formatTime(now.Add(-model.BudgetWindow))
	var claimedTurns int
	err := tx.QueryRow(`
		SELECT
		  (SELECT COUNT(*) FROM job_attempts
		     WHERE channel_id = ? AND started_at >= ?),
		  (SELECT COALESCE(SUM(COALESCE(usage_input_tokens, 0) + COALESCE(usage_output_tokens, 0)), 0)
		     FROM job_attempts WHERE channel_id = ? AND started_at >= ?),
		  (SELECT COUNT(*) FROM jobs j
		     WHERE j.channel_id = ? AND j.state = 'starting'
		       AND NOT EXISTS (SELECT 1 FROM job_attempts a WHERE a.job_id = j.id))`,
		ch.ID, cutoff, ch.ID, cutoff, ch.ID,
	).Scan(&out.TurnsUsed, &out.TokensUsed, &claimedTurns)
	if err != nil {
		return model.Budget{}, fmt.Errorf("%w: measure channel budget: %w", ErrStore, err)
	}
	out.TurnsUsed += claimedTurns
	return out, nil
}

// --- System jobs -------------------------------------------------------

// ErrNoCapacity reports coordinator work refused because a resource it must
// reserve before starting is unavailable.
//
// It is distinct from ErrConflict because the caller's response differs: a
// conflict means the request was wrong, while this means the request was right
// and there is no room for it. the design requires a rollover that cannot reserve its
// chain slot and summary turn to block "for owner action", and blocking is only
// possible if the refusal is legible as a shortage.
var ErrNoCapacity = errors.New("no capacity to reserve")

// CreateSystemJobRequest describes one piece of coordinator maintenance.
type CreateSystemJobRequest struct {
	BindingID model.ID
	Task      model.SystemTask
	// ChainID is the chain this work is charged to. the design charges an automatic
	// rollover to the chain of the queued job that triggered its evaluation;
	// an owner-requested one is charged to the chain minted by the owner's
	// request message.
	ChainID model.ID
	// HandoffDepth is the depth to record. A rollover carries the triggering
	// job's own depth rather than one more: handoff_depth counts
	// agent-to-agent hops from the human root, and coordinator
	// maintenance is not a hop. Incrementing it would let a chain near its
	// depth limit be pushed over by Veil's own housekeeping.
	HandoffDepth int
	// Reason is the audited justification recorded on the creation event.
	Reason string
	Key    model.IdempotencyKey
}

// CreateSystemJob creates coordinator work, reserving its chain slot and turn
// budget in the same transaction.
//
// the design and the plan make a system job owner-authority work: it
// bypasses awaiting_approval and is created queued in either dispatch mode.
// What it does not bypass is anything that decides whether work may *start* —
// it stays queued while the channel is paused, and it cannot start without
// chain and budget room. Those are checked here as well as at claim time,
// because the design requires a rollover to reserve before it starts rather than
// discover the shortage once it is already queued.
//
// A shortage refuses rather than quarantining. the design's quarantined(limit) is
// terminal and un-overridable, which is right for a chain that has spent its
// budget and can only continue under a new owner message. Applying it to a
// rollover would be a trap: the binding would still be over its context
// threshold, the next evaluation would create another terminal job, and no
// owner action could clear it. Refusing leaves the caller to record a visible
// system message and leave the rollover for the owner, which is what the design asks
// for.
//
// The priority is urgent, and this is the one place coordinator work outranks
// an owner's. A rollover exists to make the very turn that triggered it viable,
// so a rollover queued behind that turn would run after the context problem it
// was created to solve. Only owner *messages* may create effective urgent work;
// this is not a message, and the authority is the coordinator's own.
func (s *Store) CreateSystemJob(ctx context.Context, req CreateSystemJobRequest) (model.Job, bool, error) {
	return idempotent(ctx, s, OpSystemJobCreate, req.Key, req, func(tx *sql.Tx) (model.Job, error) {
		if _, err := model.ParseSystemTask(req.Task.String()); err != nil {
			return model.Job{}, err
		}
		binding, err := bindingInTx(tx, req.BindingID)
		if err != nil {
			return model.Job{}, err
		}
		ch, err := lockChannel(tx, binding.ChannelID)
		if err != nil {
			return model.Job{}, err
		}

		chain, err := chainInTx(tx, req.ChainID)
		if err != nil {
			return model.Job{}, err
		}
		if chain.ChannelID != ch.ID {
			return model.Job{}, fmt.Errorf(
				"%w: chain %s belongs to another channel", ErrConflict, req.ChainID)
		}
		if chain.JobCount+1 > ch.Limits.MaxJobsPerChain {
			return model.Job{}, fmt.Errorf(
				"%w: chain %s has used all %d of its job slots, so %s cannot reserve one",
				ErrNoCapacity, req.ChainID, ch.Limits.MaxJobsPerChain, req.Task)
		}
		if req.HandoffDepth > ch.Limits.MaxHandoffDepth {
			return model.Job{}, fmt.Errorf(
				"%w: chain %s is at handoff depth %d, over the limit of %d",
				ErrNoCapacity, req.ChainID, req.HandoffDepth, ch.Limits.MaxHandoffDepth)
		}

		budget, err := budgetInTx(tx, ch, s.now())
		if err != nil {
			return model.Job{}, err
		}
		if budget.Exhausted() {
			return model.Job{}, fmt.Errorf("%w: %s cannot reserve a turn because %s",
				ErrNoCapacity, req.Task, budget.Reason())
		}

		if err := enforceQueueDepth(tx, ch, req.BindingID); err != nil {
			return model.Job{}, err
		}

		ts := formatTime(s.now())
		queueSeq, err := nextCounter(tx, counterQueueSeq)
		if err != nil {
			return model.Job{}, err
		}
		job := model.Job{
			ID:           model.NewID(),
			ChannelID:    ch.ID,
			BindingID:    req.BindingID,
			Kind:         model.JobKindSystem,
			ChainID:      req.ChainID,
			HandoffDepth: req.HandoffDepth,
			SystemTask:   req.Task,
			State:        model.JobQueued,
			Priority:     model.PriorityUrgent,
			QueueSeq:     queueSeq,
			CreatedAt:    s.now(),
			UpdatedAt:    s.now(),
		}
		if err := job.Validate(); err != nil {
			return model.Job{}, err
		}
		if _, err := tx.Exec(`INSERT INTO jobs
			(id,channel_id,binding_id,kind,chain_id,handoff_depth,origin_mention_id,system_task,
			 state,quarantine_cause,priority,queue_seq,created_at,updated_at)
			VALUES (?,?,?,?,?,?,NULL,?,?,NULL,?,?,?,?)`,
			job.ID, job.ChannelID, job.BindingID, job.Kind, job.ChainID, job.HandoffDepth,
			job.SystemTask, job.State, job.Priority, job.QueueSeq, ts, ts); err != nil {
			return model.Job{}, fmt.Errorf("%w: insert system job: %w", ErrConflict, err)
		}

		// The slot is consumed by the reservation, exactly as it is for a
		// mention job, so a chain cannot be probed for free by repeated
		// rollover evaluation.
		if _, err := tx.Exec(`UPDATE chains SET job_count = job_count + 1 WHERE id = ?`, req.ChainID); err != nil {
			return model.Job{}, fmt.Errorf("%w: reserve chain slot: %w", ErrStore, err)
		}

		reason := req.Reason
		if reason == "" {
			reason = "coordinator maintenance: " + req.Task.String()
		}
		if err := appendJobEvent(tx, ts, model.JobEvent{
			JobID:     job.ID,
			Kind:      model.JobEventStateChange,
			ToState:   model.JobQueued,
			ActorType: model.AuthorSystem,
			Reason:    reason,
		}); err != nil {
			return model.Job{}, err
		}
		return job, nil
	})
}

// enforceQueueDepth refuses work past the channel's per-binding queue bound.
//
// the design lists a maximum of 100 queued jobs per binding among the safety limits.
// Only jobs in `queued` are counted, which is the literal reading: a job held
// in awaiting_approval is not in the queue and cannot start, so counting it
// would make an approval backlog block work an owner has already authorized.
func enforceQueueDepth(tx *sql.Tx, ch model.Channel, bindingID model.ID) error {
	var queued int
	if err := tx.QueryRow(
		`SELECT COUNT(*) FROM jobs WHERE binding_id = ? AND state = 'queued'`, bindingID,
	).Scan(&queued); err != nil {
		return fmt.Errorf("%w: count queued jobs: %w", ErrStore, err)
	}
	if queued >= ch.Limits.MaxQueuedPerBinding {
		return fmt.Errorf("%w: binding %s already has %d queued jobs, the channel's limit",
			ErrNoCapacity, bindingID, queued)
	}
	return nil
}

// JobEvents returns a job's audit trail in sequence order.
func (s *Store) JobEvents(ctx context.Context, jobID model.ID) ([]model.JobEvent, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id,job_id,seq,kind,from_state,to_state,actor_type,actor_id,reason,detail_json,created_at
		FROM job_events WHERE job_id = ? ORDER BY seq`, jobID)
	if err != nil {
		return nil, fmt.Errorf("%w: list job events: %w", ErrStore, err)
	}
	defer rows.Close()

	var out []model.JobEvent
	for rows.Next() {
		var (
			e                 model.JobEvent
			from, to, actorID sql.NullString
			createdAt         string
		)
		if err := rows.Scan(&e.ID, &e.JobID, &e.Seq, &e.Kind, &from, &to,
			&e.ActorType, &actorID, &e.Reason, &e.DetailJSON, &createdAt); err != nil {
			return nil, fmt.Errorf("%w: scan job event: %w", ErrStore, err)
		}
		e.FromState = scanString[model.JobState](from)
		e.ToState = scanString[model.JobState](to)
		e.ActorID = scanString[model.ID](actorID)
		if e.CreatedAt, err = parseTime(createdAt); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

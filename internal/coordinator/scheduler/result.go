package scheduler

import (
	"context"
	"fmt"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/policy"
	"github.com/Afterlife8191/veil-public/internal/coordinator/provider"
	"github.com/Afterlife8191/veil-public/internal/coordinator/store"
)

// commit turns one finished provider turn into its durable record.
//
// Everything a successful turn produced — the attempt's outcome, its usage, its
// provider session, the agent's message, that message's resolved mentions, and
// the downstream jobs they authorize — lands in the single transaction
// store.CompleteAttempt owns. This function's job is to decide
// what goes into that request, in the order the design require:
//
// 1. the pre-persistence secret gate, over the provider's output, before any
// of it can reach SQLite;
// 2. the output schema, which decides whether there is anything routable;
// 3. mention policy, which decides what each target's outcome is.
//
// The order is not interchangeable. Running the schema first would mean parsing
// and holding structured fields carved out of content the gate is about to
// refuse, and running policy first would resolve mentions from a result that
// may never be stored.
func (s *Scheduler) commit(
	ctx context.Context, job model.Job, p preparedTurn,
	attempt model.JobAttempt, result provider.TurnResult,
) (model.JobState, error) {
	if result.Outcome != provider.OutcomeSuccess {
		return s.commitFailure(ctx, attempt, result)
	}
	if err := s.checkOutputSize(p, result); err != nil {
		return s.commitOversized(ctx, attempt, result, err)
	}

	// Both the message and every mention task reach a later prompt envelope, so
	// a credential in a task is no less exposed for having arrived as
	// structured data rather than prose (the design scans non-body values as
	// complete bounded values).
	content := policy.Content{Body: result.Text}
	if result.Final != nil {
		for i, m := range result.Final.Mentions {
			content.Fields = append(content.Fields, policy.Field{
				Name:  fmt.Sprintf("mention[%d].task", i),
				Value: m.Task,
			})
		}
	}
	decision := s.opts.Gate.Inspect(model.AuthorAgent, content)

	if decision.Blocked {
		return s.commitWithheld(ctx, job, p, attempt, result, decision)
	}
	if result.Final == nil {
		return s.commitMalformed(ctx, job, p, attempt, result, decision)
	}
	return s.commitResult(ctx, job, p, attempt, result, decision)
}

// commitFailure records a blocked, failed, or cancelled turn.
//
// None of the three carries a result message. the design makes a denied tool a
// visible job outcome whose explanation is the state itself; a failure or a
// cancellation may genuinely have produced nothing, and inventing a message for
// them would put coordinator prose in the channel under an agent's name.
func (s *Scheduler) commitFailure(
	ctx context.Context, attempt model.JobAttempt, result provider.TurnResult,
) (model.JobState, error) {
	attemptState, err := result.Outcome.AttemptState()
	if err != nil {
		return "", err
	}
	jobState, err := model.JobOutcomeFor(attemptState)
	if err != nil {
		return "", err
	}
	reason := result.Outcome.String()
	if result.Failure != nil {
		reason = fmt.Sprintf("%s (%s): %s",
			result.Outcome, result.Failure.Class, result.Failure.Message)
	}
	if _, _, err := s.opts.Store.CompleteAttempt(ctx, store.CompleteAttemptRequest{
		AttemptID:         attempt.ID,
		AttemptState:      attemptState,
		JobState:          jobState,
		ProviderSessionID: result.ProviderSessionID,
		Usage:             result.Usage,
		Reason:            reason,
	}); err != nil {
		return "", err
	}
	return jobState, nil
}

// checkOutputSize refuses a result too large to store.
//
// Two bounds apply and the tighter one wins: the Veil-side per-turn output
// limit, and the channel's own maximum message size. The second is the one that
// matters in practice, and finding it here rather than inside the completion
// transaction is the whole point of this function. AppendMessage refuses an
// oversized body, so a result over the limit would fail CompleteAttempt — and a
// failed completion leaves the attempt running and the job holding the binding's
// only execution slot, which is the one state nothing else can clear.
func (s *Scheduler) checkOutputSize(p preparedTurn, result provider.TurnResult) error {
	if err := provider.CheckOutputSize(result.Text, s.opts.Limits.MaxOutputBytes); err != nil {
		return err
	}
	return provider.CheckOutputSize(result.Text, p.channel.Limits.MaxMessageBytes)
}

// commitOversized records a turn whose result was too large to store.
//
// It fails rather than truncating, which is the same answer the design gives an
// oversized human message: the message is rejected, never shortened. Storing a
// truncated agent result would put text in the channel that the agent did not
// write and a reader could not tell was incomplete, and the design already classifies
// a configuration problem as a non-transient failure needing human retry. The
// operator's remedy is to raise the channel limit or narrow the task; both are
// visible from the reason.
func (s *Scheduler) commitOversized(
	ctx context.Context, attempt model.JobAttempt, result provider.TurnResult, cause error,
) (model.JobState, error) {
	reason := "the result was not stored: " + cause.Error()
	if _, _, err := s.opts.Store.CompleteAttempt(ctx, store.CompleteAttemptRequest{
		AttemptID:         attempt.ID,
		AttemptState:      model.AttemptFailed,
		JobState:          model.JobFailed,
		ProviderSessionID: result.ProviderSessionID,
		Usage:             result.Usage,
		Reason:            reason,
	}); err != nil {
		return "", err
	}
	s.log.Warn("scheduler: provider result exceeded the storable size",
		"attempt", attempt.ID, "bytes", len(result.Text), "error", cause)
	return model.JobFailed, nil
}

// commitWithheld records a result the secret gate refused.
//
// the design: the tombstone says the result was withheld, creates no downstream
// jobs, marks the turn completed_with_warning, and requires owner action. The
// raw match, its completing bytes, and the unchecked provider output never
// reach SQLite — which is why nothing derived from result.Text appears in the
// request below, and why the mentions are dropped rather than resolved: a
// mention parsed out of content Veil discarded is not evidence of anything.
func (s *Scheduler) commitWithheld(
	ctx context.Context, job model.Job, p preparedTurn,
	attempt model.JobAttempt, result provider.TurnResult, decision policy.Decision,
) (model.JobState, error) {
	if _, _, err := s.opts.Store.CompleteAttempt(ctx, store.CompleteAttemptRequest{
		AttemptID:         attempt.ID,
		AttemptState:      model.AttemptCompletedWithWarn,
		JobState:          model.JobCompletedWithWarn,
		ProviderSessionID: result.ProviderSessionID,
		Usage:             result.Usage,
		Reason:            "the result was withheld by the pre-persistence secret gate",
		Result: &store.AttemptResultMessage{
			Kind:            model.MessageWithheld,
			ParentMessageID: p.triggerMessageID,
			Findings:        findingRequests(decision.Findings),
		},
	}); err != nil {
		return "", err
	}
	s.log.Warn("scheduler: agent result withheld",
		"job", job.ID, "attempt", attempt.ID, "reason", decision.Reason())
	return model.JobCompletedWithWarn, nil
}

// commitMalformed stores useful text that violated the output schema.
//
// The text is kept and no downstream job is created. Malformed output must
// never be guessed into an executable mention, so this path deliberately has no
// access to a mention list — there is none to have.
func (s *Scheduler) commitMalformed(
	ctx context.Context, job model.Job, p preparedTurn,
	attempt model.JobAttempt, result provider.TurnResult, decision policy.Decision,
) (model.JobState, error) {
	if _, _, err := s.opts.Store.CompleteAttempt(ctx, store.CompleteAttemptRequest{
		AttemptID:         attempt.ID,
		AttemptState:      model.AttemptCompletedWithWarn,
		JobState:          model.JobCompletedWithWarn,
		ProviderSessionID: result.ProviderSessionID,
		Usage:             result.Usage,
		Reason:            result.MalformedReason,
		Result: &store.AttemptResultMessage{
			Body:            result.Text,
			ParentMessageID: p.triggerMessageID,
		},
	}); err != nil {
		return "", err
	}
	s.log.Info("scheduler: provider result violated the output schema",
		"job", job.ID, "attempt", attempt.ID, "reason", result.MalformedReason)
	if err := s.recordFindings(ctx, job, attempt, decision); err != nil {
		return "", err
	}
	return model.JobCompletedWithWarn, nil
}

// commitResult records a schema-valid turn and the work it authorizes.
func (s *Scheduler) commitResult(
	ctx context.Context, job model.Job, p preparedTurn,
	attempt model.JobAttempt, result provider.TurnResult, decision policy.Decision,
) (model.JobState, error) {
	resolved, err := s.resolveDownstream(ctx, job, p, result.Final.Mentions, decision)
	if err != nil {
		return "", err
	}

	if _, _, err := s.opts.Store.CompleteAttempt(ctx, store.CompleteAttemptRequest{
		AttemptID:         attempt.ID,
		AttemptState:      model.AttemptCompleted,
		JobState:          model.JobCompleted,
		ProviderSessionID: result.ProviderSessionID,
		Usage:             result.Usage,
		Reason:            "the provider returned a valid structured result",
		Result: &store.AttemptResultMessage{
			Body:            result.Text,
			ParentMessageID: p.triggerMessageID,
			Mentions:        resolved,
		},
	}); err != nil {
		return "", err
	}
	if err := s.recordFindings(ctx, job, attempt, decision); err != nil {
		return "", err
	}

	// A rollover's whole point is the session that follows it. The summary is
	// committed first and the session is cleared afterwards, so a crash between
	// the two leaves the artifact stored and the old session intact — the
	// recoverable order. The reverse would lose the summary and the session
	// together.
	if job.Kind == model.JobKindSystem && job.SystemTask == model.SystemTaskRolloverSummary {
		s.completeRollover(ctx, job)
	}

	// Downstream jobs are queued or held; either way their bindings need
	// waking, and a fan-out may have targeted several.
	for _, m := range resolved {
		if m.BindingID != "" {
			s.Wake(m.BindingID)
		}
	}
	return model.JobCompleted, nil
}

// resolveDownstream decides the outcome of every mention an agent result made.
//
// Authorship is the binding that produced the result, taken from the attempt
// rather than from anything the provider said. That is what makes the
// handoff ACL meaningful: an agent cannot claim to be another role in order to
// reach an edge its own role does not have.
func (s *Scheduler) resolveDownstream(
	ctx context.Context, job model.Job, p preparedTurn,
	mentions []provider.Mention, decision policy.Decision,
) ([]store.MentionRequest, error) {
	if len(mentions) == 0 {
		return nil, nil
	}
	bindings, err := s.opts.Store.ListBindings(ctx, job.ChannelID)
	if err != nil {
		return nil, err
	}
	rules, err := s.opts.Store.ListHandoffRules(ctx, job.ChannelID)
	if err != nil {
		return nil, err
	}
	pb := make([]policy.Binding, 0, len(bindings))
	for _, b := range bindings {
		pb = append(pb, policy.Binding{ID: b.ID, Role: b.Role, Enabled: b.Enabled})
	}

	requests := make([]policy.Request, 0, len(mentions))
	for _, m := range mentions {
		requests = append(requests, policy.Request{Role: m.Role, Task: m.Task, Priority: m.Priority})
	}

	resolutions, err := policy.ResolveMentions(policy.Context{
		ChannelName:  p.channel.Name,
		DispatchMode: p.channel.DispatchMode,
		Author: policy.Author{
			Type:      model.AuthorAgent,
			BindingID: job.BindingID,
			Role:      p.binding.Role,
		},
		Bindings:         pb,
		HandoffRules:     rules,
		Quarantine:       decision.Quarantine,
		QuarantineReason: decision.Reason(),
	}, requests)
	if err != nil {
		// A duplicate target is the only error this can return, and
		// provider.FinalOutput.Validate already refuses one — a result that
		// reaches here with duplicates has bypassed the parser, which is a
		// defect worth surfacing rather than absorbing.
		return nil, err
	}

	out := make([]store.MentionRequest, 0, len(resolutions))
	for _, r := range resolutions {
		out = append(out, store.MentionRequest{
			TargetRole:        r.TargetRole,
			Task:              r.Task,
			RequestedPriority: r.RequestedPriority,
			EffectivePriority: r.EffectivePriority,
			Resolution:        r.Resolution,
			ResolutionDetail:  r.Detail,
			BindingID:         r.BindingID,
			JobState:          r.JobState,
			QuarantineCause:   r.QuarantineCause,
		})
	}
	return out, nil
}

// recordFindings persists non-blocking policy findings from a turn.
//
// Blocking findings are not recorded here: the withheld path commits its
// finding inside the completion transaction, because a tombstone that exists
// without the finding explaining it would be unexplainable. Everything else is
// advisory and is attached to the attempt afterwards.
func (s *Scheduler) recordFindings(
	ctx context.Context, job model.Job, attempt model.JobAttempt, decision policy.Decision,
) error {
	for _, f := range decision.Findings {
		record := f.Record(job.ChannelID, "")
		record.JobID = job.ID
		record.AttemptID = attempt.ID
		if err := s.opts.Store.RecordFinding(ctx, record); err != nil {
			return err
		}
	}
	return nil
}

// findingRequests converts policy findings into store requests.
func findingRequests(findings []policy.Finding) []store.FindingRequest {
	if len(findings) == 0 {
		return nil
	}
	out := make([]store.FindingRequest, 0, len(findings))
	for _, f := range findings {
		out = append(out, store.FindingRequest{
			Category:        f.Category,
			Rule:            f.Rule,
			Confidence:      f.Confidence,
			Disposition:     f.Disposition,
			Location:        f.Location,
			RedactedSnippet: f.Redacted,
		})
	}
	return out
}

// completeRollover clears the session the summary was written to replace.
func (s *Scheduler) completeRollover(ctx context.Context, job model.Job) {
	if err := s.opts.Store.SetProviderSession(ctx, job.BindingID, ""); err != nil {
		s.log.Error("scheduler: rollover could not clear the provider session",
			"binding", job.BindingID, "error", err)
		return
	}
	// The cached worker still points at the retired conversation, so it is
	// stopped rather than reused: the next turn must open a new session.
	s.retireWorker(ctx, job.BindingID)
	s.log.Info("scheduler: provider session rolled over", "binding", job.BindingID, "job", job.ID)
}

// eventSink commits normalized provider events against the running attempt.
//
// Sanitization is the event pipeline's job; an adapter that
// has not sanitized a field must not emit it, and the store already refuses a
// withheld event carrying a payload. What this layer adds is the binding
// between an event and the attempt it belongs to, which the worker cannot know:
// a worker outlives individual turns.
func (s *Scheduler) eventSink(p preparedTurn) provider.EventSink {
	bindingID := p.binding.ID
	return provider.EventSinkFunc(func(ctx context.Context, e provider.Event) error {
		s.mu.Lock()
		turn, ok := s.byBinding[bindingID]
		s.mu.Unlock()
		if !ok {
			// An event outside a turn has no attempt to belong to. Dropping it
			// is correct and worth saying: retaining it against the previous
			// attempt would misattribute activity.
			s.log.Debug("scheduler: provider event outside a turn",
				"binding", bindingID, "kind", e.Kind)
			return nil
		}
		_, err := s.opts.Store.AppendAttemptEvent(
			ctx, turn.attemptID, e.Kind, e.ProviderEventType, e.PayloadJSON)
		return err
	})
}

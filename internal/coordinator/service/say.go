package service

import (
	"context"
	"errors"
	"fmt"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/policy"
	"github.com/Afterlife8191/veil-public/internal/coordinator/store"
)

// ErrRejected reports human input refused by the pre-persistence gate.
//
// It is separate from ErrInvalidArgument because the caller cannot fix it by
// correcting a field: the content itself is what was refused, and the design makes
// the refused input intentionally unrecoverable. The error carries the redacted
// reason and never the match.
var ErrRejected = errors.New("rejected before persistence")

// SayRequest is one owner message.
type SayRequest struct {
	ChannelID model.ID
	Body      string
	// Mentions are explicit --mention targets. They are merged with the
	// shorthand parsed out of Body; naming a role both ways is one mention.
	Mentions []model.Name
	// Priority applies to every mention on the message. Only an owner may ask
	// for urgent, and this operation is owner-authenticated by construction.
	Priority model.Priority
	// Task is the mention task text. Empty falls back to the message body,
	// which is what a human means by mentioning someone in a message.
	Task string
	Key  model.IdempotencyKey
}

// SayResult is the committed outcome.
type SayResult struct {
	Message  model.Message
	Mentions []model.Mention
	Jobs     []model.Job
	Findings []model.Finding
	// ChainExhausted reports that this message consumed its chain's last
	// depth or job-count budget.
	ChainExhausted bool
}

// Say appends an owner message and creates the work its mentions authorize.
//
// The order is the milestone's whole point and is not negotiable:
//
// 1. the pre-persistence gate, before a sequence is allocated, so a refused
// message leaves no gap in the channel's ordering and no trace of its
// content;
// 2. mention resolution, which decides what each target's outcome is;
// 3. one append transaction carrying the message, its findings, its mentions,
// and its jobs.
//
// Authorship is not a parameter. Say is reachable only through an
// owner-authenticated operation, so it writes a human message; the design forbids any
// request field that could select an author, and there is none here to forbid.
func (c *Coordinator) Say(ctx context.Context, req SayRequest) (SayResult, bool, error) {
	ch, err := c.store.Channel(ctx, req.ChannelID)
	if err != nil {
		return SayResult{}, false, err
	}
	priority := req.Priority
	if priority == "" {
		priority = model.PriorityNormal
	}
	if _, err := model.ParsePriority(priority.String()); err != nil {
		return SayResult{}, false, err
	}

	task := req.Task
	if task == "" {
		task = req.Body
	}

	// The task text is scanned as a complete bounded value beside the body.
	// It reaches a provider's prompt envelope, so a credential in it is
	// no less exposed for having arrived through a flag rather than the message.
	content := policy.Content{Body: req.Body}
	if req.Task != "" {
		content.Fields = []policy.Field{{Name: "task", Value: req.Task}}
	}

	decision := c.gate.Inspect(model.AuthorHuman, content)
	if decision.Blocked {
		// The finding is kept and the message is not. An operator has to be
		// able to see that a post was refused and why; "why" is the only part
		// that may survive.
		//
		// It is recorded under this request's key and under the append's own
		// operation name, so the refusal replays like any other durable outcome:
		// an identical retry is answered from the record instead of minting a
		// second finding, and a *corrected* retry that reuses the key is refused
		// rather than written.
		//
		// The identity is a one-way fingerprint of the normalized request,
		// including the body that must not be stored. Two different credentials
		// of one format redact identically, so anything derived from the
		// findings would answer a different message with this one's refusal.
		normalized := req
		normalized.Priority = priority
		normalized.Task = task
		fingerprint, ferr := store.Fingerprint(normalized)
		if ferr != nil {
			return SayResult{}, false, ferr
		}
		out, replayed, ferr := c.store.RecordRejection(ctx, store.RejectionRequest{
			ChannelID:          ch.ID,
			Operation:          store.OpMessageAppend,
			RequestFingerprint: fingerprint,
			Reason:             decision.Reason(),
			Findings:           findingRequests(decision.Findings),
			Key:                req.Key,
		})
		if ferr != nil {
			return SayResult{}, false, ferr
		}
		if !replayed {
			c.Notify(ch.ID)
		}
		return SayResult{Findings: out.Findings}, replayed, fmt.Errorf(
			"%w: the message was not stored; resubmit it without the credential [%s]",
			ErrRejected, out.Reason)
	}

	targets := mergeMentions(policy.ParseMentions(req.Body), req.Mentions)
	requests := make([]policy.Request, 0, len(targets))
	for _, role := range targets {
		requests = append(requests, policy.Request{Role: role, Task: task, Priority: priority})
	}

	pctx, err := c.policyContext(ctx, ch, policy.Author{Type: model.AuthorHuman})
	if err != nil {
		return SayResult{}, false, err
	}
	pctx.Quarantine = decision.Quarantine
	pctx.QuarantineReason = decision.Reason()

	resolved, err := policy.ResolveMentions(pctx, requests)
	if err != nil {
		return SayResult{}, false, fmt.Errorf("%w: %w", ErrInvalidArgument, err)
	}

	out, replayed, err := c.store.AppendMessage(ctx, store.AppendMessageRequest{
		ChannelID:  ch.ID,
		AuthorType: model.AuthorHuman,
		Body:       req.Body,
		Mentions:   mentionRequests(resolved),
		Findings:   findingRequests(decision.Findings),
		Key:        req.Key,
	})
	if err != nil {
		return SayResult{}, false, err
	}
	c.Notify(ch.ID)
	// A retry created nothing, so there is nothing new for the scheduler to
	// find; waking on a replay would ask it to look for work that was already
	// dispatched the first time.
	if !replayed {
		c.wakeJobs(out.Jobs)
	}
	return SayResult{
		Message:        out.Message,
		Mentions:       out.Mentions,
		Jobs:           out.Jobs,
		Findings:       out.Findings,
		ChainExhausted: out.ChainExhausted,
	}, replayed, nil
}

// policyContext assembles the routing inputs for one channel.
func (c *Coordinator) policyContext(
	ctx context.Context, ch model.Channel, author policy.Author,
) (policy.Context, error) {
	bindings, err := c.store.ListBindings(ctx, ch.ID)
	if err != nil {
		return policy.Context{}, err
	}
	rules, err := c.store.ListHandoffRules(ctx, ch.ID)
	if err != nil {
		return policy.Context{}, err
	}
	pb := make([]policy.Binding, 0, len(bindings))
	for _, b := range bindings {
		pb = append(pb, policy.Binding{ID: b.ID, Role: b.Role, Enabled: b.Enabled})
	}
	return policy.Context{
		ChannelName:  ch.Name,
		DispatchMode: ch.DispatchMode,
		Author:       author,
		Bindings:     pb,
		HandoffRules: rules,
	}, nil
}

// mergeMentions combines parsed shorthand with explicit targets, preserving
// first-appearance order and naming each role once.
//
// Shorthand comes first because it is where the author wrote it; an explicit
// --mention of a role already named in the text adds nothing, and duplicating
// it would make the append fail on a rule the author did not break.
func mergeMentions(parsed, explicit []model.Name) []model.Name {
	seen := make(map[model.Name]bool, len(parsed)+len(explicit))
	out := make([]model.Name, 0, len(parsed)+len(explicit))
	for _, group := range [][]model.Name{parsed, explicit} {
		for _, n := range group {
			if seen[n] {
				continue
			}
			seen[n] = true
			out = append(out, n)
		}
	}
	return out
}

// mentionRequests converts policy outcomes into store requests.
func mentionRequests(resolved []policy.Resolution) []store.MentionRequest {
	out := make([]store.MentionRequest, 0, len(resolved))
	for _, r := range resolved {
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
	return out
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

package policy

import (
	"fmt"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// ErrInvalidMention reports a mention set the caller must fix rather than one
// the coordinator resolves to an outcome. the design rejects a message that targets
// the same role twice instead of multiplying it into duplicate work, and that
// is a client mistake, not a routing decision.
var ErrInvalidMention = fmt.Errorf("invalid mention")

// Request is one mention as its author supplied it.
type Request struct {
	// Channel, when set, names a channel other than the message's own. Phase 1
	// rejects it; the field exists so the rejection is explicit rather
	// than arriving as "unknown role", which would tell an operator the
	// opposite of what happened.
	Channel model.Name
	Role    model.Name
	Task    string
	// Priority is what the author asked for. An agent asking for urgent is
	// clamped and the request is retained.
	Priority model.Priority
}

// Author identifies who wrote the message carrying the mentions.
//
// Authorship is derived from the authenticated operation before it reaches this
// package. Nothing here accepts a caller-supplied identity, and nothing
// here can promote a message to owner authority.
type Author struct {
	Type model.AuthorType
	// BindingID and Role identify the authoring binding of an agent message.
	// Both are empty for a human or system author.
	BindingID model.ID
	Role      model.Name
}

// Binding is what a routing decision needs to know about a role binding.
type Binding struct {
	ID      model.ID
	Role    model.Name
	Enabled bool
}

// Context is everything a mention decision depends on, other than the mentions.
type Context struct {
	// ChannelName is the message's own channel, compared against a mention's
	// explicit channel.
	ChannelName model.Name
	// DispatchMode decides whether an authorized agent mention queues or waits
	// for approval.
	DispatchMode model.DispatchMode
	Author       Author
	// Bindings are the channel's role bindings, enabled and disabled. Disabled
	// rows must be present: a mention of a disabled role is a different outcome
	// from a mention of a role that never existed, and an operator needs to
	// know which one they are looking at.
	Bindings []Binding
	// HandoffRules are the channel's allowed agent-to-agent edges. An empty set
	// denies every agent handoff.
	HandoffRules []model.HandoffRule
	// Quarantine holds every job this message creates, because the pre-dispatch
	// gate found something. QuarantineReason is the redacted explanation.
	Quarantine       bool
	QuarantineReason string
}

// Resolution is the decided outcome for one mention.
type Resolution struct {
	TargetRole        model.Name
	Task              string
	RequestedPriority model.Priority
	EffectivePriority model.Priority
	Resolution        model.MentionResolution
	Detail            string
	// BindingID is set only when the resolution creates a job.
	BindingID model.ID
	// JobState is the state the job is created in. Empty when no job is
	// created; the store may still downgrade it to quarantined(limit).
	JobState        model.JobState
	QuarantineCause model.QuarantineCause
}

// Downgraded reports the visible priority_downgraded outcome of the design.
func (r Resolution) Downgraded() bool { return r.RequestedPriority != r.EffectivePriority }

// ResolveMentions decides the outcome of every mention on one message.
//
// It is the whole of the design–4.2, and the design's routing rules in one place, and
// it is a pure function: the same inputs give the same outcomes, with no clock,
// no database, and no ordering dependency between mentions. That is what lets
// the table below be read as the policy rather than as an implementation of it.
//
// Every mention produces a resolution. A mention that creates no job is still
// recorded with the reason it did not, because "nothing happened" and "the
// coordinator decided nothing should happen" look identical to an operator who
// is only shown the jobs.
func ResolveMentions(ctx Context, requests []Request) ([]Resolution, error) {
	byRole := make(map[model.Name]Binding, len(ctx.Bindings))
	for _, b := range ctx.Bindings {
		// An enabled binding wins: the design permits at most one enabled binding per
		// role, but disabled history may accompany it, and the live one is the
		// one a mention means.
		if existing, ok := byRole[b.Role]; ok && existing.Enabled {
			continue
		}
		byRole[b.Role] = b
	}

	seen := make(map[model.Name]bool, len(requests))
	out := make([]Resolution, 0, len(requests))
	for _, req := range requests {
		if seen[req.Role] {
			return nil, fmt.Errorf("%w: role %q is mentioned more than once", ErrInvalidMention, req.Role)
		}
		seen[req.Role] = true
		out = append(out, resolveOne(ctx, byRole, req))
	}
	return out, nil
}

// resolveOne decides one mention.
//
// The checks are ordered from the most specific reason to the least, so an
// operator is told the first thing that is actually wrong. A cross-channel
// mention of a disabled role reports the cross-channel attempt, because that is
// the decision Phase 1 made about it; reporting "disabled" would imply enabling
// the binding would help.
func resolveOne(ctx Context, byRole map[model.Name]Binding, req Request) Resolution {
	requested := req.Priority
	if requested == "" {
		requested = model.PriorityNormal
	}
	effective := requested
	detail := ""

	// the design: agent-originated mentions always have effective priority normal.
	// The request is retained rather than discarded so the downgrade is visible
	// — an agent repeatedly asking for urgent is worth being able to see.
	if ctx.Author.Type == model.AuthorAgent && effective == model.PriorityUrgent {
		effective = model.PriorityNormal
		detail = "priority_downgraded: only an owner may create urgent work"
	}

	res := Resolution{
		TargetRole:        req.Role,
		Task:              req.Task,
		RequestedPriority: requested,
		EffectivePriority: effective,
		Detail:            detail,
	}

	unresolved := func(r model.MentionResolution, format string, args ...any) Resolution {
		res.Resolution = r
		res.Detail = joinDetail(res.Detail, fmt.Sprintf(format, args...))
		return res
	}

	if req.Channel != "" && req.Channel != ctx.ChannelName {
		return unresolved(model.ResolutionCrossChannel,
			"Phase 1 does not route between channels; %q is not %q", req.Channel, ctx.ChannelName)
	}

	binding, ok := byRole[req.Role]
	if !ok {
		return unresolved(model.ResolutionUnknownRole, "no binding for role %q in this channel", req.Role)
	}
	if !binding.Enabled {
		return unresolved(model.ResolutionDisabledBinding, "the %q binding is disabled", req.Role)
	}
	// Self-mention is checked by binding identity rather than by role name: the
	// authoring binding is the thing that would be woken, and a role name can
	// be shared across channels.
	if ctx.Author.Type == model.AuthorAgent && binding.ID == ctx.Author.BindingID {
		return unresolved(model.ResolutionSelfMention, "a binding may not mention itself")
	}

	// the design: owners may mention any enabled binding; agent mentions must match
	// an allowed edge, and the default with no rules at all is deny.
	forbidden := ""
	if ctx.Author.Type == model.AuthorAgent && !HandoffAllowed(ctx.HandoffRules, ctx.Author.Role, req.Role) {
		forbidden = fmt.Sprintf("no handoff rule allows %s -> %s", ctx.Author.Role, req.Role)
	}

	res.BindingID = binding.ID
	switch {
	case forbidden != "":
		// the design: "A forbidden handoff remains visible as quarantined(policy)
		// with its reason." The reason lives in the detail, because the mention
		// resolution has to be quarantined_policy for the row to reference the
		// job the schema requires it to reference. See the design for
		// the Class II question this raised.
		res.Resolution = model.ResolutionQuarantinedPolicy
		res.JobState = model.JobQuarantined
		res.QuarantineCause = model.QuarantinePolicy
		res.Detail = joinDetail(res.Detail, forbidden)
	case ctx.Quarantine:
		res.Resolution = model.ResolutionQuarantinedPolicy
		res.JobState = model.JobQuarantined
		res.QuarantineCause = model.QuarantinePolicy
		res.Detail = joinDetail(res.Detail, ctx.QuarantineReason)
	default:
		res.Resolution = model.ResolutionResolved
		res.JobState = InitialJobState(ctx.DispatchMode, ctx.Author.Type)
	}
	return res
}

// InitialJobState is the design's dispatch decision.
//
// An owner mention queues in either mode because the owner has already made the
// dispatch decision by writing it; only an agent-originated mention can be held
// for approval. A paused channel is deliberately not consulted: pause prevents
// *starts*, not creation, and holding creation instead would lose the
// queue order that pause exists to preserve.
func InitialJobState(mode model.DispatchMode, author model.AuthorType) model.JobState {
	if author == model.AuthorAgent && mode != model.DispatchAuto {
		return model.JobAwaitingApproval
	}
	return model.JobQueued
}

// HandoffAllowed reports whether an agent in fromRole may create work for
// toRole.
//
// The default is deny and the absence of rules is not a special case: a channel
// with no handoff_rules row matches nothing, so nothing is allowed. Writing it
// this way rather than as "if len(rules) == 0 { return false }" means there is
// no second code path that could disagree with the first.
func HandoffAllowed(rules []model.HandoffRule, fromRole, toRole model.Name) bool {
	for _, r := range rules {
		if r.FromRole == fromRole && r.ToRole == toRole {
			return true
		}
	}
	return false
}

func joinDetail(existing, add string) string {
	switch {
	case add == "":
		return existing
	case existing == "":
		return add
	default:
		return existing + "; " + add
	}
}

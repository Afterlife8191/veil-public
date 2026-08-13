package scheduler

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/provider"
	"github.com/Afterlife8191/veil-public/internal/coordinator/store"
)

// contextWindow bounds how many recent messages are considered for the prompt
// envelope before the byte cap is applied.
//
// The byte cap is the real limit; this only bounds the read. Handing an
// unbounded history to Envelope.Fit would make the cost of assembling a prompt
// grow with the age of the channel, for candidates the cap was always going to
// drop.
const contextWindow = 200

// rolloverTask is the coordinator-authored instruction for a rollover summary.
//
// It asks for a handoff artifact rather than a recap: the summary's purpose is
// to survive into a fresh provider session, so what matters is the state the
// next session needs, not a narrative of the last one. It is deliberately
// explicit that the summary is the deliverable, because the agent has no other
// way to know this turn is not ordinary work.
const rolloverTask = `Veil is rolling this role's provider session over to a fresh one, and this
turn is the handoff.

Write a bounded summary that a successor with no memory of this conversation
could pick the work up from: what was being done and why, decisions already
made and the reasons behind them, what is finished, what is in flight, and the
exact next step. Name files, identifiers, and commands rather than describing
them. Leave out narrative, apologies, and anything a reader could recover from
the repository.

The summary is this turn's entire deliverable. Do not mention any role.`

// preparedTurn is everything one turn needs, resolved before any provider
// process exists.
//
// Resolution happens up front so a failure to assemble a prompt is a failure
// before the provider is launched, not after: a turn that dies half-built has
// already consumed budget and may have produced side effects, and the design refuses
// to replay it.
type preparedTurn struct {
	job      model.Job
	binding  model.Binding
	channel  model.Channel
	revision model.BindingConfigRevision
	envelope provider.Envelope
	// triggerMessageID is the message this turn answers. A result posted by
	// this turn takes it as its parent, which is what threads a reply under the
	// message that asked for it.
	triggerMessageID model.ID
}

// prepare resolves the binding, its configuration, and the prompt envelope.
func (s *Scheduler) prepare(ctx context.Context, job model.Job) (preparedTurn, error) {
	binding, err := s.opts.Store.Binding(ctx, job.BindingID)
	if err != nil {
		return preparedTurn{}, err
	}
	channel, err := s.opts.Store.Channel(ctx, job.ChannelID)
	if err != nil {
		return preparedTurn{}, err
	}
	if binding.EffectiveConfigRevision == "" {
		return preparedTurn{}, fmt.Errorf(
			"binding %s has no effective configuration revision", binding.ID)
	}
	revision, err := s.opts.Store.ConfigRevision(ctx, binding.EffectiveConfigRevision)
	if err != nil {
		return preparedTurn{}, err
	}

	trigger, task, err := s.triggerFor(ctx, job)
	if err != nil {
		return preparedTurn{}, err
	}

	roles, err := s.roleLookup(ctx, job.ChannelID)
	if err != nil {
		return preparedTurn{}, err
	}

	envelope := provider.Envelope{
		ChannelName: channel.Name,
		Role:        binding.Role,
		JobID:       job.ID,
		ChainID:     job.ChainID,
		Task:        task,
		Trigger:     envelopeMessage(trigger, roles),
	}
	if envelope.Ancestry, err = s.ancestry(ctx, trigger, roles); err != nil {
		return preparedTurn{}, err
	}

	history, err := s.opts.Store.History(ctx, job.ChannelID, trigger.Seq, contextWindow)
	if err != nil {
		return preparedTurn{}, err
	}
	candidates := make([]provider.EnvelopeMessage, 0, len(history))
	for _, m := range history {
		candidates = append(candidates, envelopeMessage(m, roles))
	}
	envelope.Fit(candidates, channel.Limits.MaxContextBytes)

	return preparedTurn{
		job: job, binding: binding, channel: channel, revision: revision,
		envelope: envelope, triggerMessageID: trigger.ID,
	}, nil
}

// triggerFor resolves the message a turn answers and the task it was given.
//
// A mention job takes both from its mention: the design makes the mention the routing
// record, so the task text lives there and nowhere else. A system job has no
// mention, and its trigger is the human message that rooted its chain — the
// nearest true answer to "what caused this", and a real message rather than a
// synthesized one that would read as coordinator instructions inside untrusted
// context.
func (s *Scheduler) triggerFor(ctx context.Context, job model.Job) (model.Message, string, error) {
	switch job.Kind {
	case model.JobKindSystem:
		chain, err := s.opts.Store.Chain(ctx, job.ChainID)
		if err != nil {
			return model.Message{}, "", err
		}
		root, err := s.opts.Store.Message(ctx, chain.RootMessageID)
		if err != nil {
			return model.Message{}, "", err
		}
		switch job.SystemTask {
		case model.SystemTaskRolloverSummary:
			return root, rolloverTask, nil
		default:
			return model.Message{}, "", fmt.Errorf("unsupported system task %q", job.SystemTask)
		}
	default:
		mention, err := s.opts.Store.MentionForJob(ctx, job.ID)
		if err != nil {
			return model.Message{}, "", err
		}
		msg, err := s.opts.Store.Message(ctx, mention.MessageID)
		if err != nil {
			return model.Message{}, "", err
		}
		return msg, mention.Task, nil
	}
}

// ancestry walks parent links back from the trigger, oldest first.
func (s *Scheduler) ancestry(
	ctx context.Context, trigger model.Message, roles map[model.ID]model.Name,
) ([]provider.EnvelopeMessage, error) {
	var out []provider.EnvelopeMessage
	seen := map[model.ID]bool{trigger.ID: true}
	at := trigger.ParentMessageID
	for range provider.MaxAncestry {
		if at == "" {
			break
		}
		// A parent cycle cannot occur through the API, which only ever names an
		// existing older message. Stopping on a repeat anyway costs one map
		// lookup and turns a corrupted row into a short prompt rather than a
		// hung coordinator.
		if seen[at] {
			break
		}
		seen[at] = true
		msg, err := s.opts.Store.Message(ctx, at)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				break
			}
			return nil, err
		}
		out = append([]provider.EnvelopeMessage{envelopeMessage(msg, roles)}, out...)
		at = msg.ParentMessageID
	}
	return out, nil
}

// roleLookup maps binding IDs to role names for author labelling.
func (s *Scheduler) roleLookup(ctx context.Context, channelID model.ID) (map[model.ID]model.Name, error) {
	bindings, err := s.opts.Store.ListBindings(ctx, channelID)
	if err != nil {
		return nil, err
	}
	out := make(map[model.ID]model.Name, len(bindings))
	for _, b := range bindings {
		out[b.ID] = b.Role
	}
	return out, nil
}

func envelopeMessage(m model.Message, roles map[model.ID]model.Name) provider.EnvelopeMessage {
	return provider.EnvelopeMessage{
		ID:   m.ID,
		Seq:  m.Seq,
		Kind: m.Kind,
		Body: m.Body,
		Author: provider.AuthorLabel(m, func(id model.ID) (model.Name, bool) {
			name, ok := roles[id]
			return name, ok
		}),
	}
}

// ensureWorker returns the binding's session actor, starting one if needed.
//
// A cached worker is reused only while it matches the effective configuration
// revision. That is what makes a warm transport warm — the session actor
// survives between turns — and what makes a configuration change take
// effect, because a worker started under a superseded revision would apply the
// wrong model, tools, or permission profile.
func (s *Scheduler) ensureWorker(ctx context.Context, p preparedTurn) (*boundWorker, error) {
	s.mu.Lock()
	cached, ok := s.workers[p.binding.ID]
	s.mu.Unlock()
	if ok && cached.revision == p.revision.ID {
		return cached, nil
	}
	if ok {
		s.retireWorker(ctx, p.binding.ID)
	}

	adapter, err := s.opts.Adapters.Adapter(p.binding.Provider)
	if err != nil {
		return nil, err
	}
	caps, err := adapter.Probe(ctx, p.binding.Executable)
	if err != nil {
		return nil, fmt.Errorf("capability probe failed: %w", err)
	}
	// the design: a binding whose adapter contract is not satisfied is unavailable
	// with an actionable error. Refusing here rather than at launch means the
	// reason reaches the job's audit trail instead of a provider's stderr.
	if reasons := caps.Unavailable(p.revision.Model.Set(), p.revision.Effort.Set()); len(reasons) > 0 {
		return nil, fmt.Errorf("the %s binding is unavailable: %s",
			p.binding.Role, strings.Join(reasons, "; "))
	}

	s.toWorkerState(ctx, p.binding.ID, model.WorkerStarting)
	worker, err := adapter.StartWorker(ctx, provider.WorkerRequest{
		BindingID:         p.binding.ID,
		ChannelID:         p.channel.ID,
		Role:              p.binding.Role,
		Provider:          p.binding.Provider,
		Executable:        p.binding.Executable,
		WorkDir:           p.channel.Root,
		ProviderSessionID: p.binding.ProviderSessionID,
		Transport:         caps.Transport,
		Limits:            s.opts.Limits,
		Config: provider.Config{
			RevisionID:         p.revision.ID,
			Revision:           p.revision.Revision,
			Model:              p.revision.Model,
			Effort:             p.revision.Effort,
			Profile:            p.revision.Profile,
			ToolsJSON:          p.revision.ToolsJSON,
			MCPJSON:            p.revision.MCPJSON,
			Instructions:       p.revision.InstructionsSnapshot,
			InstructionsDigest: p.revision.InstructionsDigest,
		},
		// Env stays empty here. the design makes the inherited environment an
		// adapter concern — recognized credential overrides are stripped by the
		// adapter that knows which ones its provider honours — and the
		// scheduler has nothing to contribute but risk.
	}, s.eventSink(p))
	if err != nil {
		s.toWorkerState(ctx, p.binding.ID, model.WorkerFailed)
		return nil, err
	}

	bw := &boundWorker{
		worker: worker, revision: p.revision.ID, adapter: adapter, version: caps.Version,
	}
	s.mu.Lock()
	s.workers[p.binding.ID] = bw
	s.mu.Unlock()
	s.toWorkerState(ctx, p.binding.ID, model.WorkerWarmIdle)
	return bw, nil
}

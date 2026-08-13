package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/policy"
	"github.com/Afterlife8191/veil-public/internal/coordinator/store"
)

// --- Channel lifecycle --------------------------------------------------

// SetDispatchMode is `veil auto on|off`.
//
// It is the only operation that changes the mode. `veil say` stores its text
// and never interprets it, so no message body can turn automatic dispatch on:
// a coordinator that read control commands out of channel content would take
// them from an agent's output too.
func (c *Coordinator) SetDispatchMode(
	ctx context.Context, channelID model.ID, mode model.DispatchMode, key model.IdempotencyKey,
) (store.SetDispatchModeResult, bool, error) {
	if _, err := model.ParseDispatchMode(mode.String()); err != nil {
		return store.SetDispatchModeResult{}, false, err
	}
	res, replayed, err := c.store.SetDispatchMode(ctx, channelID, mode, key)
	if err == nil {
		c.Notify(channelID)
	}
	return res, replayed, err
}

// SetChannelLifecycle is `veil channel pause|resume`.
func (c *Coordinator) SetChannelLifecycle(
	ctx context.Context, channelID model.ID, lifecycle model.ChannelLifecycle, key model.IdempotencyKey,
) (model.Channel, bool, error) {
	if _, err := model.ParseChannelLifecycle(lifecycle.String()); err != nil {
		return model.Channel{}, false, err
	}
	ch, replayed, err := c.store.SetChannelLifecycle(ctx, channelID, lifecycle, key)
	if err == nil {
		c.Notify(channelID)
	}
	return ch, replayed, err
}

// --- Role bindings ------------------------------------------------------

// AddAgentRequest registers one role binding.
type AddAgentRequest struct {
	ChannelID model.ID
	Role      model.Name
	Provider  model.Provider
	// Executable is the provider CLI path. Empty uses the provider's own name,
	// resolved from PATH at dispatch time by the real adapters.
	Executable string
	Profile    model.PermissionProfile
	// Model and Effort are opaque provider strings, syntax-validated here and
	// passed through untouched. Unset adds no provider flag.
	Model  model.ConfigValue
	Effort model.ConfigValue
	// InstructionsFile is read here rather than by the caller, so the digest
	// and the snapshot are taken from the same bytes.
	InstructionsFile string
	Key              model.IdempotencyKey
}

// AddAgent creates a role binding with its first configuration revision.
//
// Transport and confinement are not parameters. Transport is decided by the real adapters'
// capability probe against the installed CLI, and confinement is recorded as
// os-enforced only after every deny probe passes — so both start at
// their weaker value and are raised by evidence, never by a caller's assertion.
func (c *Coordinator) AddAgent(ctx context.Context, req AddAgentRequest) (model.Binding, bool, error) {
	if _, err := model.ParseName("role", req.Role.String()); err != nil {
		return model.Binding{}, false, err
	}
	if _, err := model.ParseProvider(req.Provider.String()); err != nil {
		return model.Binding{}, false, err
	}
	profile := req.Profile
	if profile == "" {
		profile = model.ProfileObserve
	}
	if _, err := model.ParsePermissionProfile(profile.String()); err != nil {
		return model.Binding{}, false, err
	}
	if err := validateConfigValues(req.Model, req.Effort); err != nil {
		return model.Binding{}, false, err
	}

	// The request is normalized before it identifies anything: the profile is
	// defaulted above and the executable below, so two spellings of one add are
	// one request (D1).
	normalized := req
	normalized.Profile = profile
	if normalized.Executable == "" {
		normalized.Executable = req.Provider.String()
	}

	snapshot, digest, replayed, err := c.loadInstructions(
		ctx, req.ChannelID, store.OpBindingCreate, normalized, req.InstructionsFile, req.Key)
	if err != nil {
		return model.Binding{}, replayed, err
	}
	executable := normalized.Executable

	return c.store.CreateBinding(ctx, store.CreateBindingRequest{
		ChannelID:  req.ChannelID,
		Role:       req.Role,
		Provider:   req.Provider,
		Executable: executable,
		// A binding is resumable and provider-policy until probed otherwise.
		Transport:   model.TransportResumable,
		Confinement: model.ConfinementProviderPolicy,
		Config: store.ConfigRevisionFields{
			Model:                req.Model,
			Effort:               req.Effort,
			Profile:              profile,
			InstructionsSnapshot: snapshot,
			InstructionsDigest:   digest,
			InstructionsSource:   req.InstructionsFile,
		},
		Key: req.Key,
	})
}

// ListAgents returns a channel's bindings, enabled first.
func (c *Coordinator) ListAgents(ctx context.Context, channelID model.ID) ([]model.Binding, error) {
	return c.store.ListBindings(ctx, channelID)
}

// Agent resolves one binding by role within a channel.
func (c *Coordinator) Agent(ctx context.Context, channelID model.ID, role model.Name) (model.Binding, error) {
	if _, err := model.ParseName("role", role.String()); err != nil {
		return model.Binding{}, err
	}
	return c.store.EnabledBinding(ctx, channelID, role)
}

// AgentStatus is one binding with the configuration it will run under.
type AgentStatus struct {
	Binding model.Binding
	// Effective is the revision an attempt starting now would record.
	Effective model.BindingConfigRevision
	// Pending is a newer revision waiting for the running attempt to finish,
	// if there is one.
	Pending *model.BindingConfigRevision
}

// AgentStatus reports a binding and its configuration.
func (c *Coordinator) AgentStatus(ctx context.Context, channelID model.ID, role model.Name) (AgentStatus, error) {
	b, err := c.Agent(ctx, channelID, role)
	if err != nil {
		return AgentStatus{}, err
	}
	out := AgentStatus{Binding: b}
	if b.EffectiveConfigRevision != "" {
		if out.Effective, err = c.store.ConfigRevision(ctx, b.EffectiveConfigRevision); err != nil {
			return AgentStatus{}, err
		}
	}
	if b.PendingConfigRevision != "" {
		pending, err := c.store.ConfigRevision(ctx, b.PendingConfigRevision)
		if err != nil {
			return AgentStatus{}, err
		}
		out.Pending = &pending
	}
	return out, nil
}

// SetAgentConfigRequest changes the non-reset binding settings: model and
// effort.
//
// Each field has an explicit clear, because "leave it alone" and "return it to
// the provider default" are different intents that an empty string cannot tell
// apart.
type SetAgentConfigRequest struct {
	ChannelID model.ID
	Role      model.Name
	Model     model.ConfigValue
	SetModel  bool
	NoModel   bool
	Effort    model.ConfigValue
	SetEffort bool
	NoEffort  bool
	Key       model.IdempotencyKey
}

// SetAgentConfig creates one configuration revision under the design's activation
// rules.
//
// Model and effort changes never reset the provider session: recorded spike
// evidence shows both providers resume the same session across a model change.
// Role instructions keep their own verb for exactly that reason.
func (c *Coordinator) SetAgentConfig(
	ctx context.Context, req SetAgentConfigRequest,
) (store.SetConfigRevisionResult, bool, error) {
	if req.SetModel && req.NoModel {
		return store.SetConfigRevisionResult{}, false, fmt.Errorf(
			"%w: --model and --no-model are contradictory", ErrInvalidArgument)
	}
	if req.SetEffort && req.NoEffort {
		return store.SetConfigRevisionResult{}, false, fmt.Errorf(
			"%w: --effort and --no-effort are contradictory", ErrInvalidArgument)
	}
	if !req.SetModel && !req.NoModel && !req.SetEffort && !req.NoEffort {
		return store.SetConfigRevisionResult{}, false, fmt.Errorf(
			"%w: agent set requires at least one of --model, --no-model, --effort, --no-effort",
			ErrInvalidArgument)
	}
	if err := validateConfigValues(req.Model, req.Effort); err != nil {
		return store.SetConfigRevisionResult{}, false, err
	}

	b, err := c.Agent(ctx, req.ChannelID, req.Role)
	if err != nil {
		return store.SetConfigRevisionResult{}, false, err
	}
	current, err := c.currentConfig(ctx, b)
	if err != nil {
		return store.SetConfigRevisionResult{}, false, err
	}

	// Unmentioned settings are carried forward. A revision is a complete
	// snapshot, so a change that named only the model must not silently
	// clear the effort alongside it.
	next := current
	switch {
	case req.SetModel:
		next.Model = req.Model
	case req.NoModel:
		next.Model = ""
	}
	switch {
	case req.SetEffort:
		next.Effort = req.Effort
	case req.NoEffort:
		next.Effort = ""
	}
	// Model and effort changes never reset the session.
	next.ResetsSession = false

	res, replayed, err := c.store.SetBindingConfig(ctx, b.ID, next, req.Key)
	if err == nil {
		c.Notify(req.ChannelID)
	}
	return res, replayed, err
}

// SetInstructionsRequest replaces a binding's role-instruction snapshot.
type SetInstructionsRequest struct {
	ChannelID model.ID
	Role      model.Name
	File      string
	// ResetSession must be true. the design requires the owner to confirm the reset
	// so stale role instructions cannot survive in conversation history; the
	// field exists so the confirmation is in the request rather than implied by
	// calling the operation at all.
	ResetSession bool
	Key          model.IdempotencyKey
}

// SetInstructions installs a new instruction snapshot and resets the session.
func (c *Coordinator) SetInstructions(
	ctx context.Context, req SetInstructionsRequest,
) (store.SetConfigRevisionResult, bool, error) {
	if !req.ResetSession {
		return store.SetConfigRevisionResult{}, false, fmt.Errorf(
			"%w: changing role instructions requires --reset-session: the existing provider "+
				"session still carries the old instructions", ErrInvalidArgument)
	}
	if req.File == "" {
		return store.SetConfigRevisionResult{}, false, fmt.Errorf(
			"%w: an instructions file is required", ErrInvalidArgument)
	}
	snapshot, digest, replayed, err := c.loadInstructions(
		ctx, req.ChannelID, store.OpBindingSetConfig, req, req.File, req.Key)
	if err != nil {
		return store.SetConfigRevisionResult{}, replayed, err
	}

	b, err := c.Agent(ctx, req.ChannelID, req.Role)
	if err != nil {
		return store.SetConfigRevisionResult{}, false, err
	}
	next, err := c.currentConfig(ctx, b)
	if err != nil {
		return store.SetConfigRevisionResult{}, false, err
	}
	next.InstructionsSnapshot = snapshot
	next.InstructionsDigest = digest
	next.InstructionsSource = req.File
	next.ResetsSession = true

	res, replayed, err := c.store.SetBindingConfig(ctx, b.ID, next, req.Key)
	if err == nil {
		c.Notify(req.ChannelID)
	}
	return res, replayed, err
}

// SetAgentEnabled enables or disables a binding.
func (c *Coordinator) SetAgentEnabled(
	ctx context.Context, channelID model.ID, role model.Name, enabled bool, key model.IdempotencyKey,
) (model.Binding, bool, error) {
	// The lookup deliberately does not require the binding to be in the
	// opposite state. Resolving "the enabled binding" before a disable would
	// make a retried disable fail with "no such agent" instead of replaying —
	// the request succeeded, and its retry would report that it had not.
	b, err := c.bindingByRole(ctx, channelID, role)
	if err != nil {
		return model.Binding{}, false, err
	}
	out, replayed, err := c.store.SetBindingEnabled(ctx, b.ID, enabled, key)
	if err != nil {
		return model.Binding{}, false, err
	}
	c.Notify(channelID)
	return out, replayed, nil
}

// bindingByRole finds the binding an owner means when they name a role.
//
// The enabled binding wins, because the design permits only one and it is the live
// one. With none enabled, the newest disabled row wins: an owner re-enabling a
// role means the agent they just disabled, not whichever retired binding
// happens to sort first.
func (c *Coordinator) bindingByRole(ctx context.Context, channelID model.ID, role model.Name) (model.Binding, error) {
	if _, err := model.ParseName("role", role.String()); err != nil {
		return model.Binding{}, err
	}
	bindings, err := c.store.ListBindings(ctx, channelID)
	if err != nil {
		return model.Binding{}, err
	}
	var best model.Binding
	for _, b := range bindings {
		if b.Role != role {
			continue
		}
		switch {
		case best.ID == "":
			best = b
		case b.Enabled && !best.Enabled:
			best = b
		case b.Enabled == best.Enabled && b.CreatedAt.After(best.CreatedAt):
			best = b
		}
	}
	if best.ID == "" {
		return model.Binding{}, fmt.Errorf("%w: no binding for role %q in this channel", store.ErrNotFound, role)
	}
	return best, nil
}

// currentConfig returns the revision a change should be based on.
//
// A pending revision wins over the effective one: the design makes a newer change
// supersede an older pending one, so basing the next revision on the effective
// configuration would silently discard settings the owner has already asked for
// but which have not activated yet.
func (c *Coordinator) currentConfig(ctx context.Context, b model.Binding) (store.ConfigRevisionFields, error) {
	id := b.EffectiveConfigRevision
	if b.PendingConfigRevision != "" {
		id = b.PendingConfigRevision
	}
	if id == "" {
		return store.ConfigRevisionFields{Profile: model.ProfileObserve}, nil
	}
	rev, err := c.store.ConfigRevision(ctx, id)
	if err != nil {
		return store.ConfigRevisionFields{}, err
	}
	return store.ConfigRevisionFields{
		Model:                rev.Model,
		Effort:               rev.Effort,
		Profile:              rev.Profile,
		ToolsJSON:            rev.ToolsJSON,
		MCPJSON:              rev.MCPJSON,
		InstructionsSnapshot: rev.InstructionsSnapshot,
		InstructionsDigest:   rev.InstructionsDigest,
		InstructionsSource:   rev.InstructionsSource,
	}, nil
}

// --- Handoff ACL --------------------------------------------------------

// SetHandoff allows or denies one agent-to-agent edge.
func (c *Coordinator) SetHandoff(
	ctx context.Context, channelID model.ID, from, to model.Name, allow bool, key model.IdempotencyKey,
) (store.SetHandoffRuleResult, bool, error) {
	for label, role := range map[string]model.Name{"--from": from, "--to": to} {
		if _, err := model.ParseName(label+" role", role.String()); err != nil {
			return store.SetHandoffRuleResult{}, false, err
		}
	}
	var (
		res      store.SetHandoffRuleResult
		replayed bool
		err      error
	)
	if allow {
		res, replayed, err = c.store.AllowHandoff(ctx, channelID, from, to, key)
	} else {
		res, replayed, err = c.store.DenyHandoff(ctx, channelID, from, to, key)
	}
	if err == nil && res.Changed {
		c.Notify(channelID)
	}
	return res, replayed, err
}

// ListHandoffRules returns a channel's allowed edges.
func (c *Coordinator) ListHandoffRules(ctx context.Context, channelID model.ID) ([]model.HandoffRule, error) {
	return c.store.ListHandoffRules(ctx, channelID)
}

// Findings returns a channel's redacted findings, newest first.
func (c *Coordinator) Findings(ctx context.Context, channelID model.ID, limit int) ([]model.Finding, error) {
	return c.store.Findings(ctx, channelID, clampLimit(limit))
}

// --- Shared helpers -----------------------------------------------------

// validateConfigValues applies the design's syntax check to model and effort.
//
// Both are opaque provider data and are validated only for shape: no leading
// dash, no whitespace, no control bytes, bounded length. Veil keeps no model
// catalogue and never decides availability itself, so a value it does not
// recognise is passed through, and a value it cannot safely place in an
// argument array is refused.
func validateConfigValues(modelValue, effort model.ConfigValue) error {
	if modelValue != "" {
		if _, err := model.ParseConfigValue("model", modelValue.String()); err != nil {
			return err
		}
	}
	if effort != "" {
		if _, err := model.ParseConfigValue("effort", effort.String()); err != nil {
			return err
		}
	}
	return nil
}

// rejectedInstructions is the identity of a refused instruction-bearing
// request: the operation's own request record, plus the digest of the file it
// named.
//
// The digest rather than the snapshot, because the snapshot is the refused
// content and the digest already identifies it uniquely. The request record is
// included whole, so a field added to either request type participates without
// anyone remembering to add it here.
type rejectedInstructions struct {
	Request            any
	InstructionsDigest string
}

// loadInstructions reads a role-instruction file under the channel's bound and
// applies the design's pre-persistence gate to it, recording the refusal if it hits.
//
// The snapshot is a complete bounded non-text field that the design requires be
// scanned, and it is durable: it is copied verbatim into a configuration
// revision and from there into every prompt envelope the binding runs under.
// An earlier review found both write paths handing an unread file straight to the
// store, so a credential in a role-instruction file reached SQLite and its WAL —
// the one outcome the gate exists to prevent.
//
// The channel is resolved *before* the file is opened, because the bound has to
// exist before the read that it bounds. an earlier review: checking the length of an
// already-loaded snapshot bounds the scanner and the store while leaving the
// daemon's own allocation open, so a large file turned a local configuration
// request into a memory-exhaustion path. The limit is the channel's context
// bound, because the snapshot is a component of the envelope that limit governs.
//
// Only the blocking stage acts here. A pre-dispatch hit quarantines the *jobs* a
// message creates, and a configuration change creates none; an owner editing
// their own role file is not the untrusted-routing case that stage exists for.
func (c *Coordinator) loadInstructions(
	ctx context.Context, channelID model.ID, operation string, request any, path string, key model.IdempotencyKey,
) (snapshot, digest string, replayed bool, err error) {
	ch, err := c.store.Channel(ctx, channelID)
	if err != nil {
		return "", "", false, err
	}
	snapshot, digest, err = readInstructions(path, ch.Limits.MaxContextBytes)
	if err != nil || snapshot == "" {
		return snapshot, digest, false, err
	}

	decision := c.gate.Inspect(model.AuthorHuman, policy.Content{
		Fields: []policy.Field{{Name: "instructions", Value: snapshot}},
	})
	if !decision.Blocked {
		return snapshot, digest, false, nil
	}

	fingerprint, err := store.Fingerprint(rejectedInstructions{Request: request, InstructionsDigest: digest})
	if err != nil {
		return "", "", false, err
	}
	out, replayed, err := c.store.RecordRejection(ctx, store.RejectionRequest{
		ChannelID:          ch.ID,
		Operation:          operation,
		RequestFingerprint: fingerprint,
		Reason:             decision.Reason(),
		Findings:           findingRequests(decision.Findings),
		Key:                key,
	})
	if err != nil {
		return "", "", false, err
	}
	if !replayed {
		c.Notify(ch.ID)
	}
	// The path is named and the content is not. The owner supplied the path and
	// needs it to find the file again; nothing else about the file may survive.
	return "", "", replayed, fmt.Errorf(
		"%w: the role instructions in %s were not stored; remove the credential and retry [%s]",
		ErrRejected, path, out.Reason)
}

// readInstructions loads a role-instruction file under a byte bound and digests
// it.
//
// The snapshot and the digest are taken from the same read, so they cannot
// describe different bytes — a digest computed by the caller and a snapshot
// read here would disagree the moment the file changed between the two.
//
// The reader consumes at most limit+1 bytes, which is what makes the bound
// real: an exactly-limit file is accepted and an over-limit one is refused
// without the rest of it ever being read. The property is the hard O(limit) read
// bound, not an exact allocation — io.ReadAll may hold spare slice capacity, and
// claiming otherwise would overstate what this guarantees. The size is never
// taken from stat: a device, a growing file, or a FIFO reports a size that has
// nothing to do with what a read returns.
func readInstructions(path string, limit int) (snapshot, digest string, err error) {
	if path == "" {
		// The empty snapshot's digest is still the digest of what is stored.
		sum := sha256.Sum256(nil)
		return "", hex.EncodeToString(sum[:]), nil
	}
	f, err := os.Open(path)
	if err != nil {
		return "", "", fmt.Errorf("%w: read instructions: %w", ErrInvalidArgument, err)
	}
	defer f.Close()

	data, err := io.ReadAll(io.LimitReader(f, int64(limit)+1))
	if err != nil {
		return "", "", fmt.Errorf("%w: read instructions: %w", ErrInvalidArgument, err)
	}
	if len(data) > limit {
		return "", "", fmt.Errorf(
			"%w: role instructions in %s are over the channel's context limit of %d bytes",
			ErrInvalidArgument, path, limit)
	}
	sum := sha256.Sum256(data)
	return string(data), hex.EncodeToString(sum[:]), nil
}

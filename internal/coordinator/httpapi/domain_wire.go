package httpapi

import (
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/service"
	"github.com/Afterlife8191/veil-public/internal/coordinator/store"
)

// SayBody is the POST /v1/channels/{ref}/messages request.
//
// There is no author field. the design derives authorship from the authenticated
// operation, so a client cannot name one — and the absence of the field is a
// stronger guarantee than validating it would be.
type SayBody struct {
	Body string `json:"body"`
	// Mentions are explicit targets, merged with the @role shorthand parsed
	// from Body.
	Mentions []string `json:"mentions,omitempty"`
	// Priority applies to every mention. Only an owner may ask for urgent, and
	// this route is owner-authenticated.
	Priority string `json:"priority,omitempty"`
	// Task overrides the mention task text, which otherwise repeats the body.
	Task string `json:"task,omitempty"`
}

// DispatchModeBody is the `veil auto on|off` request.
type DispatchModeBody struct {
	Mode string `json:"mode"`
}

// LifecycleBody is the `veil channel pause|resume` request.
type LifecycleBody struct {
	Lifecycle string `json:"lifecycle"`
}

// AddAgentBody registers a role binding.
type AddAgentBody struct {
	Role     string `json:"role"`
	Provider string `json:"provider"`
	// Executable is optional; empty resolves the provider's own name at
	// dispatch time.
	Executable string `json:"executable,omitempty"`
	Profile    string `json:"profile,omitempty"`
	Model      string `json:"model,omitempty"`
	Effort     string `json:"effort,omitempty"`
	// InstructionsFile is a path the coordinator reads. The coordinator and the
	// client run as the same user, so a path is the honest interface: sending
	// the contents would double the ways an instruction snapshot can differ
	// from the file it came from.
	InstructionsFile string `json:"instructions_file,omitempty"`
}

// SetAgentConfigBody changes model and effort.
//
// The pointers are load-bearing: a nil field means "leave it alone" and a
// present empty string would be a value. Clearing is a separate boolean so that
// intent is explicit on the wire rather than encoded as an absence.
type SetAgentConfigBody struct {
	Model    *string `json:"model,omitempty"`
	NoModel  bool    `json:"no_model,omitempty"`
	Effort   *string `json:"effort,omitempty"`
	NoEffort bool    `json:"no_effort,omitempty"`
}

// SetInstructionsBody replaces a role-instruction snapshot.
type SetInstructionsBody struct {
	File string `json:"file"`
	// ResetSession must be true: the design requires the owner to confirm that the
	// provider session carrying the old instructions is discarded.
	ResetSession bool `json:"reset_session"`
}

// SetEnabledBody enables or disables a binding.
type SetEnabledBody struct {
	Enabled bool `json:"enabled"`
}

// SetHandoffBody allows or denies one agent-to-agent edge.
type SetHandoffBody struct {
	From  string `json:"from"`
	To    string `json:"to"`
	Allow bool   `json:"allow"`
}

// MentionView is one resolved mention.
//
// RequestedPriority and EffectivePriority are both present because their
// difference is the visible priority_downgraded outcome of the design; a single
// "priority" field would hide exactly the thing an operator needs to see.
type MentionView struct {
	ID                string `json:"id"`
	TargetRole        string `json:"target_role"`
	Task              string `json:"task"`
	RequestedPriority string `json:"requested_priority"`
	EffectivePriority string `json:"effective_priority"`
	Downgraded        bool   `json:"downgraded"`
	Resolution        string `json:"resolution"`
	ResolutionDetail  string `json:"resolution_detail,omitempty"`
	JobID             string `json:"job_id,omitempty"`
}

// FindingView is one redacted policy finding. It carries a redacted snippet and
// no path by which a client could obtain the match.
type FindingView struct {
	ID          string    `json:"id"`
	MessageID   string    `json:"message_id,omitempty"`
	JobID       string    `json:"job_id,omitempty"`
	Category    string    `json:"category"`
	Rule        string    `json:"rule"`
	Confidence  string    `json:"confidence"`
	Disposition string    `json:"disposition"`
	Location    string    `json:"location,omitempty"`
	Redacted    string    `json:"redacted_snippet,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
}

// SayView is the committed outcome of a post.
type SayView struct {
	Message  MessageView   `json:"message"`
	Mentions []MentionView `json:"mentions"`
	Jobs     []JobView     `json:"jobs"`
	Findings []FindingView `json:"findings"`
	// ChainExhausted reports that this message consumed its chain's last depth
	// or job-count budget, so no further automatic work can follow from it.
	ChainExhausted bool `json:"chain_exhausted"`
}

// DispatchModeView reports a mode change and the work it caught.
type DispatchModeView struct {
	Channel ChannelView `json:"channel"`
	// HeldJobs are the queued agent-originated jobs moved to awaiting_approval.
	HeldJobs []string `json:"held_jobs"`
}

// BindingView is one role binding.
type BindingView struct {
	ID       string `json:"id"`
	Role     string `json:"role"`
	Provider string `json:"provider"`
	// Executable is the configured CLI. It is a local path, which an owner is
	// entitled to see: this is an owner-only route.
	Executable string `json:"executable"`
	// Transport and Confinement are recorded capability, not configuration. A
	// warm transport or an os-enforced label appears only after the probe that
	// earns it.
	Transport   string `json:"transport"`
	Confinement string `json:"confinement"`
	WorkerState string `json:"worker_state"`
	// HasSession reports whether a provider session exists, never its ID: the
	// session is opaque provider state and nothing outside the adapter needs
	// the value.
	HasSession bool      `json:"has_session"`
	Enabled    bool      `json:"enabled"`
	CreatedAt  time.Time `json:"created_at"`
	UpdatedAt  time.Time `json:"updated_at"`
}

// ConfigRevisionView is one immutable binding configuration snapshot.
//
// The instruction snapshot itself is not included — only its digest and source.
// The snapshot can be long, is already on disk where the owner put it, and a
// listing that printed it would bury everything else.
type ConfigRevisionView struct {
	ID       string `json:"id"`
	Revision int64  `json:"revision"`
	// Model and Effort are empty when unset, which means the provider CLI's own
	// default and adds no flag.
	Model               string     `json:"model,omitempty"`
	Effort              string     `json:"effort,omitempty"`
	Profile             string     `json:"profile"`
	InstructionsDigest  string     `json:"instructions_digest"`
	InstructionsSource  string     `json:"instructions_source,omitempty"`
	ResetsSession       bool       `json:"resets_session"`
	CreatedAt           time.Time  `json:"created_at"`
	ActivatedAt         *time.Time `json:"activated_at,omitempty"`
	SupersededAt        *time.Time `json:"superseded_at,omitempty"`
	InstructionsPresent bool       `json:"instructions_present"`
}

// AgentStatusView is a binding with the configuration it will run under.
type AgentStatusView struct {
	Binding   BindingView         `json:"binding"`
	Effective *ConfigRevisionView `json:"effective_config,omitempty"`
	// Pending is a newer revision waiting for a running attempt to finish.
	Pending *ConfigRevisionView `json:"pending_config,omitempty"`
}

// ConfigRevisionResultView reports how a configuration change was applied.
type ConfigRevisionResultView struct {
	Revision ConfigRevisionView `json:"revision"`
	// Activated is false when a running attempt deferred activation.
	Activated bool `json:"activated"`
	// SupersededRevision is a pending revision this change visibly replaced.
	SupersededRevision string `json:"superseded_revision,omitempty"`
	// AffectedJobs are the not-yet-started jobs that received an audit event
	// linking this revision to their chain.
	AffectedJobs []string `json:"affected_jobs"`
}

// HandoffRuleView is one allowed edge.
type HandoffRuleView struct {
	ID        string    `json:"id"`
	From      string    `json:"from"`
	To        string    `json:"to"`
	CreatedAt time.Time `json:"created_at"`
}

// HandoffChangeView reports an ACL change.
type HandoffChangeView struct {
	Rule    HandoffRuleView `json:"rule"`
	Allowed bool            `json:"allowed"`
	// Changed is false when the edge was already in the requested state.
	Changed bool `json:"changed"`
}

func mentionView(m model.Mention) MentionView {
	return MentionView{
		ID:                m.ID.String(),
		TargetRole:        m.TargetRole.String(),
		Task:              m.Task,
		RequestedPriority: string(m.RequestedPriority),
		EffectivePriority: string(m.EffectivePriority),
		Downgraded:        m.Downgraded(),
		Resolution:        string(m.Resolution),
		ResolutionDetail:  m.ResolutionDetail,
		JobID:             m.JobID.String(),
	}
}

func findingView(f model.Finding) FindingView {
	return FindingView{
		ID:          f.ID.String(),
		MessageID:   f.MessageID.String(),
		JobID:       f.JobID.String(),
		Category:    f.Category,
		Rule:        f.Rule,
		Confidence:  string(f.Confidence),
		Disposition: string(f.Disposition),
		Location:    f.Location,
		Redacted:    f.RedactedSnippet,
		CreatedAt:   f.CreatedAt,
	}
}

func sayView(r service.SayResult) SayView {
	out := SayView{
		Message:        messageView(r.Message),
		Mentions:       make([]MentionView, 0, len(r.Mentions)),
		Jobs:           make([]JobView, 0, len(r.Jobs)),
		Findings:       make([]FindingView, 0, len(r.Findings)),
		ChainExhausted: r.ChainExhausted,
	}
	for _, m := range r.Mentions {
		out.Mentions = append(out.Mentions, mentionView(m))
	}
	for _, j := range r.Jobs {
		out.Jobs = append(out.Jobs, jobView(j))
	}
	for _, f := range r.Findings {
		out.Findings = append(out.Findings, findingView(f))
	}
	return out
}

func bindingView(b model.Binding) BindingView {
	return BindingView{
		ID:          b.ID.String(),
		Role:        b.Role.String(),
		Provider:    string(b.Provider),
		Executable:  b.Executable,
		Transport:   string(b.Transport),
		Confinement: string(b.Confinement),
		WorkerState: string(b.WorkerState),
		HasSession:  b.ProviderSessionID != "",
		Enabled:     b.Enabled,
		CreatedAt:   b.CreatedAt,
		UpdatedAt:   b.UpdatedAt,
	}
}

func configRevisionView(r model.BindingConfigRevision) ConfigRevisionView {
	out := ConfigRevisionView{
		ID:                  r.ID.String(),
		Revision:            r.Revision,
		Model:               r.Model.String(),
		Effort:              r.Effort.String(),
		Profile:             string(r.Profile),
		InstructionsDigest:  r.InstructionsDigest,
		InstructionsSource:  r.InstructionsSource,
		ResetsSession:       r.ResetsSession,
		CreatedAt:           r.CreatedAt,
		InstructionsPresent: r.InstructionsSnapshot != "",
	}
	if !r.ActivatedAt.IsZero() {
		t := r.ActivatedAt
		out.ActivatedAt = &t
	}
	if !r.SupersededAt.IsZero() {
		t := r.SupersededAt
		out.SupersededAt = &t
	}
	return out
}

func agentStatusView(s service.AgentStatus) AgentStatusView {
	out := AgentStatusView{Binding: bindingView(s.Binding)}
	if s.Effective.ID != "" {
		v := configRevisionView(s.Effective)
		out.Effective = &v
	}
	if s.Pending != nil {
		v := configRevisionView(*s.Pending)
		out.Pending = &v
	}
	return out
}

func configRevisionResultView(r store.SetConfigRevisionResult) ConfigRevisionResultView {
	out := ConfigRevisionResultView{
		Revision:           configRevisionView(r.Revision),
		Activated:          r.Activated,
		SupersededRevision: r.SupersededRevision.String(),
		AffectedJobs:       make([]string, 0, len(r.AffectedJobs)),
	}
	for _, id := range r.AffectedJobs {
		out.AffectedJobs = append(out.AffectedJobs, id.String())
	}
	return out
}

func handoffRuleView(h model.HandoffRule) HandoffRuleView {
	return HandoffRuleView{
		ID:        h.ID.String(),
		From:      h.FromRole.String(),
		To:        h.ToRole.String(),
		CreatedAt: h.CreatedAt,
	}
}

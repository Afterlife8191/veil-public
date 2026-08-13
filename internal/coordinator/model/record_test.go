package model

import (
	"strings"
	"testing"
	"time"
)

// TestDefaultLimitsMatchDesign pins the configurable defaults in
// the design. A silent change here changes loop protection.
func TestDefaultLimitsMatchDesign(t *testing.T) {
	l := DefaultLimits()
	checks := []struct {
		name string
		got  int
		want int
	}{
		{"max automatic handoff depth", l.MaxHandoffDepth, 8},
		{"max automatic jobs per chain", l.MaxJobsPerChain, 16},
		{"max queued jobs per binding", l.MaxQueuedPerBinding, 100},
		{"max message size", l.MaxMessageBytes, 64 * 1024},
		{"max context envelope", l.MaxContextBytes, 128 * 1024},
		{"hourly turn budget (optional)", l.HourlyTurnBudget, 0},
		{"hourly token budget (optional)", l.HourlyTokenBudget, 0},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("%s = %d, want %d", c.name, c.got, c.want)
		}
	}
	if err := l.Validate(); err != nil {
		t.Fatalf("DefaultLimits() failed validation: %v", err)
	}
}

func TestLimitsValidate(t *testing.T) {
	mut := func(f func(*Limits)) Limits {
		l := DefaultLimits()
		f(&l)
		return l
	}
	tests := []struct {
		name string
		l    Limits
		ok   bool
	}{
		{"defaults", DefaultLimits(), true},
		{"budgets configured", mut(func(l *Limits) { l.HourlyTurnBudget, l.HourlyTokenBudget = 10, 1000 }), true},

		// Zero is not "unbounded" — it would remove the loop protection.
		{"zero depth", mut(func(l *Limits) { l.MaxHandoffDepth = 0 }), false},
		{"zero jobs per chain", mut(func(l *Limits) { l.MaxJobsPerChain = 0 }), false},
		{"zero queue depth", mut(func(l *Limits) { l.MaxQueuedPerBinding = 0 }), false},
		{"zero message bytes", mut(func(l *Limits) { l.MaxMessageBytes = 0 }), false},
		{"zero context bytes", mut(func(l *Limits) { l.MaxContextBytes = 0 }), false},
		{"negative depth", mut(func(l *Limits) { l.MaxHandoffDepth = -1 }), false},
		{"negative turn budget", mut(func(l *Limits) { l.HourlyTurnBudget = -1 }), false},
		{"negative token budget", mut(func(l *Limits) { l.HourlyTokenBudget = -1 }), false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.l.Validate()
			if tc.ok && err != nil {
				t.Fatalf("Validate() = %v, want accepted", err)
			}
			if !tc.ok && err == nil {
				t.Fatal("Validate() accepted, want rejection")
			}
		})
	}
}

func validChannel() Channel {
	return Channel{
		ID:           NewID(),
		Name:         "project-a",
		Root:         "/projects/project-a",
		DispatchMode: DispatchManual,
		Lifecycle:    ChannelActive,
		Limits:       DefaultLimits(),
		NextSeq:      1,
		CreatedAt:    time.Now(),
	}
}

func TestChannelValidate(t *testing.T) {
	tests := []struct {
		name string
		mut  func(*Channel)
		ok   bool
	}{
		{"valid", func(*Channel) {}, true},
		{"paused", func(c *Channel) { c.Lifecycle = ChannelPaused }, true},

		{"bad id", func(c *Channel) { c.ID = "nope" }, false},
		{"empty id", func(c *Channel) { c.ID = "" }, false},
		{"bad name", func(c *Channel) { c.Name = "Sigma_Bot" }, false},
		{"name with newline", func(c *Channel) { c.Name = "project-a\n" }, false},
		{"empty root", func(c *Channel) { c.Root = "" }, false},
		{"bad dispatch mode", func(c *Channel) { c.DispatchMode = "sometimes" }, false},
		{"bad lifecycle", func(c *Channel) { c.Lifecycle = "sleeping" }, false},
		{"zero next seq", func(c *Channel) { c.NextSeq = 0 }, false},
		{"negative next seq", func(c *Channel) { c.NextSeq = -1 }, false},
		{"bad limits", func(c *Channel) { c.Limits.MaxJobsPerChain = 0 }, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := validChannel()
			tc.mut(&c)
			assertValidate(t, c.Validate(), tc.ok)
		})
	}
}

func TestChainValidate(t *testing.T) {
	valid := func() Chain {
		return Chain{
			ID:            NewID(),
			ChannelID:     NewID(),
			RootMessageID: NewID(),
			JobCount:      0,
			State:         ChainActive,
			CreatedAt:     time.Now(),
		}
	}
	tests := []struct {
		name string
		mut  func(*Chain)
		ok   bool
	}{
		{"valid", func(*Chain) {}, true},
		{"exhausted", func(c *Chain) { c.State = ChainExhausted }, true},
		{"counted jobs", func(c *Chain) { c.JobCount = 16 }, true},

		{"bad id", func(c *Chain) { c.ID = "x" }, false},
		{"missing channel", func(c *Chain) { c.ChannelID = "" }, false},
		{"missing root message", func(c *Chain) { c.RootMessageID = "" }, false},
		{"negative job count", func(c *Chain) { c.JobCount = -1 }, false},
		{"bad state", func(c *Chain) { c.State = "spent" }, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := valid()
			tc.mut(&c)
			assertValidate(t, c.Validate(), tc.ok)
		})
	}
}

func validBinding() Binding {
	return Binding{
		ID:          NewID(),
		ChannelID:   NewID(),
		Role:        "builder",
		Provider:    ProviderCodex,
		Executable:  "/usr/bin/codex",
		WorkerState: WorkerStopped,
		Transport:   TransportResumable,
		Confinement: ConfinementProviderPolicy,
		Enabled:     true,
		CreatedAt:   time.Now(),
	}
}

func TestBindingValidate(t *testing.T) {
	tests := []struct {
		name string
		mut  func(*Binding)
		ok   bool
	}{
		{"valid", func(*Binding) {}, true},
		{"with session", func(b *Binding) {
			b.ProviderSessionID = "019f94ca-e53e-70e3-9fe4-3e90b0ce0685"
		}, true},
		{"with revisions", func(b *Binding) {
			b.EffectiveConfigRevision = NewID()
			b.PendingConfigRevision = NewID()
		}, true},
		{"os-enforced", func(b *Binding) { b.Confinement = ConfinementOSEnforced }, true},

		{"bad role", func(b *Binding) { b.Role = "Builder" }, false},
		{"bad provider", func(b *Binding) { b.Provider = "gemini" }, false},
		{"empty executable", func(b *Binding) { b.Executable = "" }, false},
		{"bad worker state", func(b *Binding) { b.WorkerState = "napping" }, false},
		{"bad transport", func(b *Binding) { b.Transport = "hot" }, false},
		{"bad confinement", func(b *Binding) { b.Confinement = "airtight" }, false},
		// A session ID reaches a provider argument array; a leading dash
		// would be parsed as a flag.
		{"session id with leading dash", func(b *Binding) { b.ProviderSessionID = "-rf" }, false},
		{"session id with newline", func(b *Binding) { b.ProviderSessionID = "abc\n" }, false},
		{"bad effective revision", func(b *Binding) { b.EffectiveConfigRevision = "nope" }, false},
		{"bad pending revision", func(b *Binding) { b.PendingConfigRevision = "nope" }, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b := validBinding()
			tc.mut(&b)
			assertValidate(t, b.Validate(), tc.ok)
		})
	}
}

func validRevision() BindingConfigRevision {
	return BindingConfigRevision{
		ID:                 NewID(),
		BindingID:          NewID(),
		Revision:           1,
		Profile:            ProfileWorkspace,
		InstructionsDigest: strings.Repeat("a", 64),
		CreatedAt:          time.Now(),
	}
}

func TestBindingConfigRevisionValidate(t *testing.T) {
	tests := []struct {
		name string
		mut  func(*BindingConfigRevision)
		ok   bool
	}{
		{"valid pending", func(*BindingConfigRevision) {}, true},
		{"model and effort set", func(r *BindingConfigRevision) {
			r.Model, r.Effort = "claude-opus-5[1m]", "xhigh"
		}, true},
		{"model unset means provider default", func(r *BindingConfigRevision) {
			r.Model, r.Effort = "", ""
		}, true},
		{"activated", func(r *BindingConfigRevision) { r.ActivatedAt = time.Now() }, true},
		{"superseded", func(r *BindingConfigRevision) { r.SupersededAt = time.Now() }, true},
		{"resets session", func(r *BindingConfigRevision) { r.ResetsSession = true }, true},

		{"revision zero", func(r *BindingConfigRevision) { r.Revision = 0 }, false},
		{"revision negative", func(r *BindingConfigRevision) { r.Revision = -1 }, false},
		{"bad model", func(r *BindingConfigRevision) { r.Model = "--dangerously-skip-permissions" }, false},
		{"bad effort", func(r *BindingConfigRevision) { r.Effort = "high; rm -rf /" }, false},
		{"bad profile", func(r *BindingConfigRevision) { r.Profile = "unrestricted" }, false},
		{"short digest", func(r *BindingConfigRevision) { r.InstructionsDigest = "abc" }, false},
		{"uppercase digest", func(r *BindingConfigRevision) { r.InstructionsDigest = strings.Repeat("A", 64) }, false},
		{"non-hex digest", func(r *BindingConfigRevision) { r.InstructionsDigest = strings.Repeat("z", 64) }, false},
		// A revision cannot both have activated and have been superseded
		// before activating.
		{"activated and superseded", func(r *BindingConfigRevision) {
			r.ActivatedAt, r.SupersededAt = time.Now(), time.Now()
		}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := validRevision()
			tc.mut(&r)
			assertValidate(t, r.Validate(), tc.ok)
		})
	}
}

func TestBindingConfigRevisionPending(t *testing.T) {
	r := validRevision()
	if !r.Pending() {
		t.Error("a fresh revision must report Pending() = true")
	}
	r.ActivatedAt = time.Now()
	if r.Pending() {
		t.Error("an activated revision must not report Pending()")
	}
	r = validRevision()
	r.SupersededAt = time.Now()
	if r.Pending() {
		t.Error("a superseded revision must not report Pending()")
	}
}

func validMessage() Message {
	return Message{
		ID:         NewID(),
		ChannelID:  NewID(),
		Seq:        1,
		Kind:       MessageChat,
		Origin:     OriginNative,
		AuthorType: AuthorHuman,
		Body:       "design the auth change",
		ChainID:    NewID(),
		RequestKey: "post-1",
		CreatedAt:  time.Now(),
	}
}

func TestMessageValidate(t *testing.T) {
	tests := []struct {
		name string
		mut  func(*Message)
		ok   bool
	}{
		{"valid human", func(*Message) {}, true},
		{"agent names its binding", func(m *Message) {
			m.AuthorType, m.AuthorID = AuthorAgent, NewID()
		}, true},
		{"system has no author id", func(m *Message) {
			m.AuthorType, m.AuthorID, m.Kind = AuthorSystem, "", MessageSystemEvent
		}, true},
		{"legacy import", func(m *Message) {
			m.AuthorType, m.Origin, m.LegacyJSON = AuthorSystem, OriginLegacyV1, `{"from":"planner"}`
		}, true},
		{"withheld tombstone", func(m *Message) {
			m.Kind, m.Body, m.WithheldFindingID = MessageWithheld, "", NewID()
		}, true},
		// An administrative system event is caused by no job and roots no
		// work, so it belongs to no chain (the design, decided 2026-08-06).
		{"chainless system event", func(m *Message) {
			m.AuthorType, m.AuthorID, m.Kind, m.ChainID = AuthorSystem, "", MessageSystemEvent, ""
		}, true},

		{"zero seq", func(m *Message) { m.Seq = 0 }, false},
		{"negative seq", func(m *Message) { m.Seq = -1 }, false},
		{"missing chain", func(m *Message) { m.ChainID = "" }, false},
		// Only a system event may be chainless: an agent message without one
		// would escape the depth and job-count budgets entirely.
		{"chainless agent message", func(m *Message) {
			m.AuthorType, m.AuthorID, m.ChainID = AuthorAgent, NewID(), ""
		}, false},
		{"malformed chain", func(m *Message) { m.ChainID = "not-an-id" }, false},
		{"bad kind", func(m *Message) { m.Kind = "shout" }, false},
		{"bad origin", func(m *Message) { m.Origin = "imported" }, false},
		{"bad author type", func(m *Message) { m.AuthorType = "robot" }, false},
		// Authorship is derived from the operation; a system message
		// claiming an author would misreport who acted.
		{"system with author id", func(m *Message) {
			m.AuthorType, m.AuthorID = AuthorSystem, NewID()
		}, false},
		{"agent without author id", func(m *Message) { m.AuthorType = AuthorAgent }, false},
		{"bad parent id", func(m *Message) { m.ParentMessageID = "nope" }, false},
		{"bad request key", func(m *Message) { m.RequestKey = "key with spaces" }, false},
		// The whole point of a tombstone is that the content is gone.
		{"withheld with a body", func(m *Message) {
			m.Kind, m.WithheldFindingID = MessageWithheld, NewID()
			m.Body = "sk-live-not-actually-a-key"
		}, false},
		{"withheld without finding", func(m *Message) { m.Kind, m.Body = MessageWithheld, "" }, false},
		{"chat referencing a withheld finding", func(m *Message) { m.WithheldFindingID = NewID() }, false},
		{"native message with legacy metadata", func(m *Message) { m.LegacyJSON = `{"from":"x"}` }, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := validMessage()
			tc.mut(&m)
			assertValidate(t, m.Validate(), tc.ok)
		})
	}
}

func validMention() Mention {
	return Mention{
		ID:                NewID(),
		MessageID:         NewID(),
		ChannelID:         NewID(),
		TargetRole:        "reviewer",
		Task:              "review the change",
		RequestedPriority: PriorityNormal,
		EffectivePriority: PriorityNormal,
		Resolution:        ResolutionResolved,
		JobID:             NewID(),
		CreatedAt:         time.Now(),
	}
}

func TestMentionValidate(t *testing.T) {
	tests := []struct {
		name string
		mut  func(*Mention)
		ok   bool
	}{
		{"valid resolved", func(*Mention) {}, true},
		{"owner urgent", func(m *Mention) {
			m.RequestedPriority, m.EffectivePriority = PriorityUrgent, PriorityUrgent
		}, true},
		{"agent urgent downgraded", func(m *Mention) {
			m.RequestedPriority, m.EffectivePriority = PriorityUrgent, PriorityNormal
		}, true},
		{"unresolved has no job", func(m *Mention) {
			m.Resolution, m.JobID = ResolutionUnknownRole, ""
		}, true},
		{"quarantined has a job", func(m *Mention) { m.Resolution = ResolutionQuarantinedPolicy }, true},

		{"bad target role", func(m *Mention) { m.TargetRole = "In_quisitor" }, false},
		{"bad resolution", func(m *Mention) { m.Resolution = "maybe" }, false},
		// The coordinator may only ever clamp priority downward.
		{"escalated priority", func(m *Mention) {
			m.RequestedPriority, m.EffectivePriority = PriorityNormal, PriorityUrgent
		}, false},
		{"resolved without a job", func(m *Mention) { m.JobID = "" }, false},
		{"quarantined without a job", func(m *Mention) {
			m.Resolution, m.JobID = ResolutionQuarantinedLimit, ""
		}, false},
		{"unresolved with a job", func(m *Mention) { m.Resolution = ResolutionUnknownRole }, false},
		{"self mention with a job", func(m *Mention) { m.Resolution = ResolutionSelfMention }, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := validMention()
			tc.mut(&m)
			assertValidate(t, m.Validate(), tc.ok)
		})
	}
}

// TestMentionDowngraded covers the visible priority_downgraded signal from
// the design and acceptance scenario 5.
func TestMentionDowngraded(t *testing.T) {
	tests := []struct {
		name                 string
		requested, effective Priority
		want                 bool
	}{
		{"agent urgent clamped", PriorityUrgent, PriorityNormal, true},
		{"owner urgent honored", PriorityUrgent, PriorityUrgent, false},
		{"normal", PriorityNormal, PriorityNormal, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := Mention{RequestedPriority: tc.requested, EffectivePriority: tc.effective}
			if got := m.Downgraded(); got != tc.want {
				t.Fatalf("Downgraded() = %v, want %v", got, tc.want)
			}
		})
	}
}

func validJob() Job {
	return Job{
		ID:              NewID(),
		ChannelID:       NewID(),
		BindingID:       NewID(),
		Kind:            JobKindMention,
		ChainID:         NewID(),
		HandoffDepth:    0,
		OriginMentionID: NewID(),
		State:           JobQueued,
		Priority:        PriorityNormal,
		QueueSeq:        1,
		CreatedAt:       time.Now(),
	}
}

func TestJobValidate(t *testing.T) {
	tests := []struct {
		name string
		mut  func(*Job)
		ok   bool
	}{
		{"valid mention job", func(*Job) {}, true},
		{"system job names its task and no mention", func(j *Job) {
			j.Kind, j.OriginMentionID = JobKindSystem, ""
			j.SystemTask = SystemTaskRolloverSummary
		}, true},
		{"system job without a task cannot be executed", func(j *Job) {
			j.Kind, j.OriginMentionID = JobKindSystem, ""
		}, false},
		{"system job with an unknown task", func(j *Job) {
			j.Kind, j.OriginMentionID = JobKindSystem, ""
			j.SystemTask = SystemTask("compact")
		}, false},
		{"mention job must not carry a system task", func(j *Job) {
			j.SystemTask = SystemTaskRolloverSummary
		}, false},
		{"quarantined policy", func(j *Job) {
			j.State, j.QuarantineCause = JobQuarantined, QuarantinePolicy
		}, true},
		{"quarantined limit", func(j *Job) {
			j.State, j.QuarantineCause = JobQuarantined, QuarantineLimit
		}, true},
		{"deep handoff", func(j *Job) { j.HandoffDepth = 8 }, true},

		{"negative depth", func(j *Job) { j.HandoffDepth = -1 }, false},
		{"bad kind", func(j *Job) { j.Kind = "chore" }, false},
		{"bad state", func(j *Job) { j.State = "pondering" }, false},
		{"bad priority", func(j *Job) { j.Priority = "critical" }, false},
		{"quarantined without cause", func(j *Job) { j.State = JobQuarantined }, false},
		{"queued with cause", func(j *Job) { j.QuarantineCause = QuarantinePolicy }, false},
		{"mention job without mention", func(j *Job) { j.OriginMentionID = "" }, false},
		{"system job with a mention", func(j *Job) { j.Kind = JobKindSystem }, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			j := validJob()
			tc.mut(&j)
			assertValidate(t, j.Validate(), tc.ok)
		})
	}
}

func TestJobEventValidate(t *testing.T) {
	valid := func() JobEvent {
		return JobEvent{
			ID:        NewID(),
			JobID:     NewID(),
			Seq:       1,
			Kind:      JobEventStateChange,
			FromState: JobQueued,
			ToState:   JobStarting,
			ActorType: AuthorSystem,
			CreatedAt: time.Now(),
		}
	}
	tests := []struct {
		name string
		mut  func(*JobEvent)
		ok   bool
	}{
		{"valid state change", func(*JobEvent) {}, true},
		{"creation has no from state", func(e *JobEvent) { e.FromState = "" }, true},
		{"override with reason", func(e *JobEvent) {
			e.Kind, e.FromState, e.ToState = JobEventOverride, "", ""
			e.ActorType, e.Reason = AuthorHuman, "quoted example, not a live injection"
		}, true},
		{"config revision", func(e *JobEvent) {
			e.Kind, e.FromState, e.ToState = JobEventConfigRevision, "", ""
		}, true},

		{"zero seq", func(e *JobEvent) { e.Seq = 0 }, false},
		{"bad kind", func(e *JobEvent) { e.Kind = "shrug" }, false},
		{"bad actor", func(e *JobEvent) { e.ActorType = "ghost" }, false},
		{"state change without to state", func(e *JobEvent) { e.ToState = "" }, false},
		{"state change with bad from state", func(e *JobEvent) { e.FromState = "nope" }, false},
		// Acceptance scenario 24: an override is only auditable with a reason.
		{"override without reason", func(e *JobEvent) {
			e.Kind, e.FromState, e.ToState = JobEventOverride, "", ""
		}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := valid()
			tc.mut(&e)
			assertValidate(t, e.Validate(), tc.ok)
		})
	}
}

func validAttempt() JobAttempt {
	return JobAttempt{
		ID:               NewID(),
		JobID:            NewID(),
		AttemptNumber:    1,
		ConfigRevisionID: NewID(),
		Provider:         ProviderClaude,
		ChannelID:        NewID(),
		BindingID:        NewID(),
		ProviderVersion:  "2.1.218",
		Transport:        TransportWarm,
		State:            AttemptRunning,
		DeliveryID:       NewID(),
		StartedAt:        time.Now(),
	}
}

func TestJobAttemptValidate(t *testing.T) {
	tests := []struct {
		name string
		mut  func(*JobAttempt)
		ok   bool
	}{
		{"valid running", func(*JobAttempt) {}, true},
		{"terminal with end time", func(a *JobAttempt) {
			a.State, a.EndedAt = AttemptCompleted, time.Now()
		}, true},
		{"with session", func(a *JobAttempt) {
			a.ProviderSessionID = "0842d574-6749-4eff-b233-be601b414f64"
		}, true},

		{"attempt number zero", func(a *JobAttempt) { a.AttemptNumber = 0 }, false},
		{"missing channel id", func(a *JobAttempt) { a.ChannelID = "" }, false},
		{"missing binding id", func(a *JobAttempt) { a.BindingID = "" }, false},
		{"missing config revision", func(a *JobAttempt) { a.ConfigRevisionID = "" }, false},
		{"missing delivery id", func(a *JobAttempt) { a.DeliveryID = "" }, false},
		{"bad provider", func(a *JobAttempt) { a.Provider = "gemini" }, false},
		{"bad transport", func(a *JobAttempt) { a.Transport = "hot" }, false},
		{"bad state", func(a *JobAttempt) { a.State = "queued" }, false},
		{"bad session id", func(a *JobAttempt) { a.ProviderSessionID = "-rf" }, false},
		// A terminal attempt with no end time would make elapsed-time and
		// budget accounting silently wrong.
		{"terminal without end time", func(a *JobAttempt) { a.State = AttemptCompleted }, false},
		{"running with end time", func(a *JobAttempt) { a.EndedAt = time.Now() }, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a := validAttempt()
			tc.mut(&a)
			assertValidate(t, a.Validate(), tc.ok)
		})
	}
}

// TestProcessIdentityRecorded covers the design: without all three of boot ID, PID
// start time, and process-group membership, a restart must block the binding
// rather than signal anything.
func TestProcessIdentityRecorded(t *testing.T) {
	full := ProcessIdentity{PID: 42, PGID: 42, BootID: "boot-1", StartTicks: 900, Executable: "/usr/bin/codex"}
	if !full.Recorded() {
		t.Fatal("a fully recorded identity must report Recorded() = true")
	}
	partial := []struct {
		name string
		mut  func(*ProcessIdentity)
	}{
		{"no pid", func(p *ProcessIdentity) { p.PID = 0 }},
		{"no pgid", func(p *ProcessIdentity) { p.PGID = 0 }},
		{"no boot id", func(p *ProcessIdentity) { p.BootID = "" }},
		{"no start ticks", func(p *ProcessIdentity) { p.StartTicks = 0 }},
		{"negative pid", func(p *ProcessIdentity) { p.PID = -1 }},
	}
	for _, tc := range partial {
		t.Run(tc.name, func(t *testing.T) {
			p := full
			tc.mut(&p)
			if p.Recorded() {
				t.Fatal("an incomplete identity must report Recorded() = false")
			}
		})
	}
}

func TestAttemptEventValidate(t *testing.T) {
	valid := func() AttemptEvent {
		return AttemptEvent{
			ID:                NewID(),
			AttemptID:         NewID(),
			Seq:               1,
			Kind:              AttemptEventProgress,
			Cursor:            1,
			ProviderEventType: "stream_event",
			PayloadJSON:       `{"delta":"hello"}`,
			CreatedAt:         time.Now(),
		}
	}
	tests := []struct {
		name string
		mut  func(*AttemptEvent)
		ok   bool
	}{
		{"valid", func(*AttemptEvent) {}, true},
		{"gap", func(e *AttemptEvent) { e.Kind, e.PayloadJSON = AttemptEventGap, "" }, true},
		{"unknown is retained redacted", func(e *AttemptEvent) { e.Kind = AttemptEventUnknown }, true},
		{"withheld carries no payload", func(e *AttemptEvent) {
			e.Kind, e.PayloadJSON = AttemptEventWithheld, ""
		}, true},

		{"zero seq", func(e *AttemptEvent) { e.Seq = 0 }, false},
		{"zero cursor", func(e *AttemptEvent) { e.Cursor = 0 }, false},
		{"bad kind", func(e *AttemptEvent) { e.Kind = "thinking" }, false},
		// The withheld event exists to stand in for content that must not be
		// stored; a payload on it would defeat the entire gate.
		{"withheld with payload", func(e *AttemptEvent) { e.Kind = AttemptEventWithheld }, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := valid()
			tc.mut(&e)
			assertValidate(t, e.Validate(), tc.ok)
		})
	}
}

func TestFindingValidate(t *testing.T) {
	valid := func() Finding {
		return Finding{
			ID:              NewID(),
			ChannelID:       NewID(),
			Category:        "secret",
			Rule:            "secret/aws-access-key-id",
			Confidence:      ConfidenceHigh,
			Disposition:     DispositionReject,
			Location:        "body offset 128",
			RedactedSnippet: "AKIA****************",
			CreatedAt:       time.Now(),
		}
	}
	tests := []struct {
		name string
		mut  func(*Finding)
		ok   bool
	}{
		{"valid", func(*Finding) {}, true},
		{"medium quarantines", func(f *Finding) {
			f.Confidence, f.Disposition = ConfidenceMedium, DispositionQuarantine
		}, true},
		{"withhold", func(f *Finding) { f.Disposition = DispositionWithhold }, true},

		{"empty category", func(f *Finding) { f.Category = "" }, false},
		{"empty rule", func(f *Finding) { f.Rule = "" }, false},
		{"bad confidence", func(f *Finding) { f.Confidence = "certain" }, false},
		{"bad disposition", func(f *Finding) { f.Disposition = "delete" }, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := valid()
			tc.mut(&f)
			assertValidate(t, f.Validate(), tc.ok)
		})
	}
}

func TestHandoffRuleValidate(t *testing.T) {
	valid := func() HandoffRule {
		return HandoffRule{
			ID:        NewID(),
			ChannelID: NewID(),
			FromRole:  "builder",
			ToRole:    "reviewer",
			CreatedAt: time.Now(),
		}
	}
	tests := []struct {
		name string
		mut  func(*HandoffRule)
		ok   bool
	}{
		{"valid", func(*HandoffRule) {}, true},
		{"bad id", func(h *HandoffRule) { h.ID = "x" }, false},
		{"missing channel", func(h *HandoffRule) { h.ChannelID = "" }, false},
		{"bad from role", func(h *HandoffRule) { h.FromRole = "Builder" }, false},
		{"bad to role", func(h *HandoffRule) { h.ToRole = "reviewer\n" }, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := valid()
			tc.mut(&h)
			assertValidate(t, h.Validate(), tc.ok)
		})
	}
}

func assertValidate(t *testing.T, err error, wantOK bool) {
	t.Helper()
	if wantOK && err != nil {
		t.Fatalf("Validate() = %v, want accepted", err)
	}
	if !wantOK && err == nil {
		t.Fatal("Validate() accepted, want rejection")
	}
}

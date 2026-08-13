package httpapi

import (
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/service"
)

// HealthView is the unauthenticated-local readiness answer.
type HealthView struct {
	Status string `json:"status"`
}

// VersionView is the unauthenticated-local protocol answer.
type VersionView struct {
	API           string `json:"api"`
	Veil          string `json:"veil"`
	SchemaVersion int    `json:"schema_version"`
}

// StatusView is the owner's operational snapshot.
//
// Uptime is seconds rather than a Go duration string so a non-Go client does
// not have to parse "1h2m3s".
type StatusView struct {
	PID             int       `json:"pid"`
	StartedAt       time.Time `json:"started_at"`
	UptimeSeconds   float64   `json:"uptime_seconds"`
	SocketPath      string    `json:"socket_path"`
	DatabasePath    string    `json:"database_path"`
	StateDir        string    `json:"state_dir"`
	SchemaVersion   int       `json:"schema_version"`
	APIVersion      string    `json:"api_version"`
	VeilVersion     string    `json:"veil_version"`
	TokenGeneration uint64    `json:"token_generation"`
	OpenStreams     int       `json:"open_streams"`
	Channels        int       `json:"channels"`
}

// ChannelView is a channel as clients see it.
type ChannelView struct {
	ID           string     `json:"id"`
	Name         string     `json:"name"`
	Root         string     `json:"root"`
	DispatchMode string     `json:"dispatch_mode"`
	Lifecycle    string     `json:"lifecycle"`
	Limits       LimitsView `json:"limits"`
	NextSeq      int64      `json:"next_seq"`
	CreatedAt    time.Time  `json:"created_at"`
	UpdatedAt    time.Time  `json:"updated_at"`
}

// LimitsView is a channel's configured bounds.
type LimitsView struct {
	MaxHandoffDepth     int `json:"max_handoff_depth"`
	MaxJobsPerChain     int `json:"max_jobs_per_chain"`
	MaxQueuedPerBinding int `json:"max_queued_per_binding"`
	MaxMessageBytes     int `json:"max_message_bytes"`
	MaxContextBytes     int `json:"max_context_bytes"`
	HourlyTurnBudget    int `json:"hourly_turn_budget"`
	HourlyTokenBudget   int `json:"hourly_token_budget"`
}

// MessageView is one channel event.
//
// Body is omitted for a withheld message because there is none: a withheld
// tombstone stores no content by construction, and a "" body field
// would invite a client to render an empty message rather than the withheld
// notice the finding reference is there for.
type MessageView struct {
	ID         string    `json:"id"`
	ChannelID  string    `json:"channel_id"`
	Seq        int64     `json:"seq"`
	Kind       string    `json:"kind"`
	Origin     string    `json:"origin"`
	AuthorType string    `json:"author_type"`
	AuthorID   string    `json:"author_id,omitempty"`
	Body       string    `json:"body,omitempty"`
	ChainID    string    `json:"chain_id"`
	ParentID   string    `json:"parent_message_id,omitempty"`
	FindingID  string    `json:"withheld_finding_id,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
	// Cursor is the opaque stream position of this event. A client that
	// reconnects passes the last one it saw.
	Cursor string `json:"cursor"`
}

// JobView is one durable work item.
type JobView struct {
	ID              string    `json:"id"`
	ChannelID       string    `json:"channel_id"`
	BindingID       string    `json:"binding_id"`
	Kind            string    `json:"kind"`
	ChainID         string    `json:"chain_id"`
	HandoffDepth    int       `json:"handoff_depth"`
	State           string    `json:"state"`
	QuarantineCause string    `json:"quarantine_cause,omitempty"`
	Priority        string    `json:"priority"`
	QueueSeq        int64     `json:"queue_seq"`
	OriginMentionID string    `json:"origin_mention_id,omitempty"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`
}

// TokenRotationView reports a completed rotation. It carries the generation
// and the path, never the token: the new value exists only in the file.
type TokenRotationView struct {
	Generation uint64 `json:"generation"`
	TokenPath  string `json:"token_path"`
	// DurabilityWarning is present only when the new token is live but its
	// directory entry could not be flushed. It is reported rather than turned
	// into an error because the rotation did happen: a caller that treated it
	// as a failure and retried would rotate twice.
	DurabilityWarning string `json:"durability_warning,omitempty"`
}

// StopView acknowledges a shutdown request.
type StopView struct {
	Stopping bool `json:"stopping"`
}

// LogsView is a page of coordinator log lines.
type LogsView struct {
	Lines []string `json:"lines"`
}

// CreateChannelBody is the POST /v1/channels request.
type CreateChannelBody struct {
	Name string `json:"name"`
	Root string `json:"root"`
	// DispatchMode defaults to manual, the safe mode for an unconfigured
	// channel.
	DispatchMode string `json:"dispatch_mode,omitempty"`
}

func healthView(h service.Health) HealthView { return HealthView{Status: h.Status} }

func versionView(v service.VersionInfo) VersionView {
	return VersionView{API: v.API, Veil: v.Veil, SchemaVersion: v.Schema}
}

func statusView(s service.Status) StatusView {
	return StatusView{
		PID:             s.PID,
		StartedAt:       s.StartedAt,
		UptimeSeconds:   s.Uptime.Seconds(),
		SocketPath:      s.SocketPath,
		DatabasePath:    s.DatabasePath,
		StateDir:        s.StateDir,
		SchemaVersion:   s.SchemaVersion,
		APIVersion:      s.APIVersion,
		VeilVersion:     s.VeilVersion,
		TokenGeneration: s.TokenGeneration,
		OpenStreams:     s.OpenStreams,
		Channels:        s.Channels,
	}
}

func channelView(c model.Channel) ChannelView {
	return ChannelView{
		ID:           c.ID.String(),
		Name:         c.Name.String(),
		Root:         c.Root,
		DispatchMode: c.DispatchMode.String(),
		Lifecycle:    string(c.Lifecycle),
		Limits: LimitsView{
			MaxHandoffDepth:     c.Limits.MaxHandoffDepth,
			MaxJobsPerChain:     c.Limits.MaxJobsPerChain,
			MaxQueuedPerBinding: c.Limits.MaxQueuedPerBinding,
			MaxMessageBytes:     c.Limits.MaxMessageBytes,
			MaxContextBytes:     c.Limits.MaxContextBytes,
			HourlyTurnBudget:    c.Limits.HourlyTurnBudget,
			HourlyTokenBudget:   c.Limits.HourlyTokenBudget,
		},
		NextSeq:   c.NextSeq,
		CreatedAt: c.CreatedAt,
		UpdatedAt: c.UpdatedAt,
	}
}

func messageView(m model.Message) MessageView {
	return MessageView{
		ID:         m.ID.String(),
		ChannelID:  m.ChannelID.String(),
		Seq:        m.Seq,
		Kind:       string(m.Kind),
		Origin:     string(m.Origin),
		AuthorType: string(m.AuthorType),
		AuthorID:   m.AuthorID.String(),
		Body:       m.Body,
		ChainID:    m.ChainID.String(),
		ParentID:   m.ParentMessageID.String(),
		FindingID:  m.WithheldFindingID.String(),
		CreatedAt:  m.CreatedAt,
		Cursor:     encodeCursor(m.ChannelID, m.Seq),
	}
}

func jobView(j model.Job) JobView {
	return JobView{
		ID:              j.ID.String(),
		ChannelID:       j.ChannelID.String(),
		BindingID:       j.BindingID.String(),
		Kind:            string(j.Kind),
		ChainID:         j.ChainID.String(),
		HandoffDepth:    j.HandoffDepth,
		State:           string(j.State),
		QuarantineCause: string(j.QuarantineCause),
		Priority:        string(j.Priority),
		QueueSeq:        j.QueueSeq,
		OriginMentionID: j.OriginMentionID.String(),
		CreatedAt:       j.CreatedAt,
		UpdatedAt:       j.UpdatedAt,
	}
}

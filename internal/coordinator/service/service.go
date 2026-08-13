// Package service holds Veil v2's use cases: the only layer that composes the
// store, the owner token, and the coordinator's runtime facts into operations
// a client can ask for.
//
// It is deliberately free of HTTP and CLI concerns. A use case takes validated
// arguments and returns records or a typed error; it
// never sees a request, a header, a status code, or a flag. That is what lets
// the CLI, the Phase 2 TUI, and the Phase 3 GUI share one business-rule path
// instead of three implementations that drift.
//
// This package is the domain surface: channels, role bindings, handoff rules,
// and the posting path. Say is the operation the rest of the package exists to
// make safe — it runs the pre-persistence gate, then mention policy, then one
// atomic append — and it is the only place those three meet.
package service

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/Afterlife8191/veil-public/detect"
	"github.com/Afterlife8191/veil-public/internal/coordinator/auth"
	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/paths"
	"github.com/Afterlife8191/veil-public/internal/coordinator/policy"
	"github.com/Afterlife8191/veil-public/internal/coordinator/store"
)

// APIVersion is the wire contract version served under /v1.
const APIVersion = "v1"

// Version is the coordinator build identity reported by /v1/version.
//
// It is a plain constant rather than something read from build metadata: the
// version endpoint is unauthenticated-local, so everything it can say
// has to be safe to say to any process on the machine, and a constant cannot
// accidentally start carrying a module path or an ldflags value.
const Version = "0.3.0-dev"

// ErrInvalidArgument reports an argument the use case rejected before touching
// the store. It is separate from the store's errors so the transport can map a
// caller mistake to a different status than a storage conflict.
var ErrInvalidArgument = errors.New("invalid argument")

// ErrUnavailable reports a capability this coordinator was not configured
// with, such as log reading when no log file is in use.
var ErrUnavailable = errors.New("unavailable")

// Options configure a Coordinator.
type Options struct {
	// Store is the open database. Required.
	Store *store.Store
	// Owner holds the owner token and its rotation. Required.
	Owner *auth.Owner
	// Paths are the resolved storage locations, reported by status.
	Paths paths.Paths
	// Stop requests coordinator shutdown. Required only if the daemon
	// supports being stopped through the API; a nil Stop makes the operation
	// report ErrUnavailable rather than pretending to succeed.
	Stop func()
	// LogPath is the file `daemon logs` reads. Empty disables log reading.
	LogPath string
	// StartedAt is the process start time, for uptime.
	StartedAt time.Time
	// Now overrides the clock, for tests.
	Now func() time.Time
	// Dispatcher is the scheduler. Nil means jobs are created and never
	// executed, which is the earlier behaviour and what a read-only tool wants.
	Dispatcher Dispatcher
	// Rules is the detector rule set the content gate runs. Nil uses the
	// built-in set. A caller supplying its own gets policy's classification
	// applied to it, which means any rule it adds is reported and never acts
	// (policy.UnclassifiedRules names them).
	Rules []detect.Rule
}

// Coordinator is the use-case layer.
type Coordinator struct {
	store   *store.Store
	owner   *auth.Owner
	paths   paths.Paths
	stop    func()
	logPath string
	started time.Time
	now     func() time.Time
	gate    *policy.Gate

	dispatcher Dispatcher

	events *broker
}

// New builds a Coordinator.
func New(opts Options) (*Coordinator, error) {
	if opts.Store == nil {
		return nil, fmt.Errorf("%w: service requires a store", ErrInvalidArgument)
	}
	if opts.Owner == nil {
		return nil, fmt.Errorf("%w: service requires an owner token", ErrInvalidArgument)
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.StartedAt.IsZero() {
		opts.StartedAt = opts.Now()
	}
	if opts.Rules == nil {
		opts.Rules = detect.BuiltinRules()
	}
	// A rule set may add detectors; it may not quietly redefine one whose match
	// destroys or holds content. policy.ClassOf already demotes such a rule to
	// report-only, so this refusal is not what makes the gate safe — it is what
	// makes the demotion audible. An operator who overrode
	// `secret/aws-access-key` intended to change what gets rejected, and a
	// coordinator that started with a silently weaker gate would be the worst
	// available outcome.
	if redefined := policy.RedefinedActingRules(opts.Rules); len(redefined) > 0 {
		return nil, fmt.Errorf(
			"%w: rules %v reuse the name of a reviewed rule that acts on its matches; "+
				"changing that set requires security review, so rename them instead",
			ErrInvalidArgument, redefined)
	}
	return &Coordinator{
		dispatcher: opts.Dispatcher,
		store:      opts.Store,
		owner:      opts.Owner,
		paths:      opts.Paths,
		stop:       opts.Stop,
		logPath:    opts.LogPath,
		started:    opts.StartedAt,
		now:        opts.Now,
		gate:       policy.NewGate(opts.Rules),
		events:     newBroker(),
	}, nil
}

// Owner exposes the token verifier to the transport's authentication
// middleware. It is the one piece of the service the transport needs by
// reference rather than by call.
func (c *Coordinator) Owner() *auth.Owner { return c.owner }

// Health and VersionInfo are answerable to any process on the machine, so
// neither may reveal project, channel, binding, job, path, or configuration
// data. Having no field that could carry one is a stronger guarantee
// than remembering not to fill one in.

// Health is the readiness answer.
type Health struct {
	// Status is "ready" once the coordinator is serving.
	Status string
}

// Health reports process readiness. Serving the request at all is most of the
// answer; the field exists so a client can distinguish a coordinator from
// whatever else might answer on a socket.
func (c *Coordinator) Health() Health { return Health{Status: "ready"} }

// VersionInfo is the protocol negotiation answer.
type VersionInfo struct {
	// API is the served wire contract, currently "v1".
	API string
	// Veil is the coordinator build version.
	Veil string
	// Schema is the database schema version this binary requires. It is a
	// property of the binary, not of any database: it tells a client whether
	// its expectations match, and reveals nothing about stored data.
	Schema int
}

// Version reports protocol and build versions.
func (c *Coordinator) Version() (VersionInfo, error) {
	schema, err := store.SchemaVersion()
	if err != nil {
		return VersionInfo{}, err
	}
	return VersionInfo{API: APIVersion, Veil: Version, Schema: schema}, nil
}

// Status is the owner's operational snapshot of the coordinator itself.
//
// The per-channel and per-binding detail the design describes for `veil status`
// needs binding, worker, and transport reporting that this layer does not carry
// yet. What is here is what the daemon owns: is a coordinator running, where is
// its state, and which token generation is live.
type Status struct {
	PID             int
	StartedAt       time.Time
	Uptime          time.Duration
	SocketPath      string
	DatabasePath    string
	StateDir        string
	SchemaVersion   int
	APIVersion      string
	VeilVersion     string
	TokenGeneration uint64
	OpenStreams     int
	Channels        int
}

// Status collects the coordinator's operational state.
func (c *Coordinator) Status(ctx context.Context) (Status, error) {
	version, err := c.Version()
	if err != nil {
		return Status{}, err
	}
	channels, err := c.store.ListChannels(ctx)
	if err != nil {
		return Status{}, err
	}
	now := c.now()
	return Status{
		PID:           os.Getpid(),
		StartedAt:     c.started,
		Uptime:        now.Sub(c.started),
		SocketPath:    c.paths.Socket,
		DatabasePath:  c.store.Path(),
		StateDir:      c.paths.StateDir,
		SchemaVersion: version.Schema,
		APIVersion:    version.API,
		VeilVersion:   version.Veil,
		// The generation, never the token: a status call is exactly the sort
		// of output that ends up pasted into an issue.
		TokenGeneration: c.owner.Generation(),
		OpenStreams:     c.owner.StreamCount(),
		Channels:        len(channels),
	}, nil
}

// CreateChannelRequest describes a channel registration.
type CreateChannelRequest struct {
	Name model.Name
	// Root is the project root as the caller supplied it. The use case
	// canonicalizes it; the store only enforces uniqueness.
	Root string
	// DispatchMode defaults to manual when empty.
	DispatchMode model.DispatchMode
	Key          model.IdempotencyKey
}

// CreateChannel registers a channel against one canonical project root.
//
// Canonicalization happens here rather than in the store because resolving a
// path is a filesystem concern and the store deliberately refuses to do it
// (store.CreateChannelRequest). It matters for correctness, not tidiness:
// the design permits one channel per root, and two spellings of the same directory —
// a relative path, a trailing slash, a symlink — would otherwise register as
// two roots and let one project run under two channels.
func (c *Coordinator) CreateChannel(ctx context.Context, req CreateChannelRequest) (model.Channel, bool, error) {
	if _, err := model.ParseName("channel name", req.Name.String()); err != nil {
		return model.Channel{}, false, err
	}
	root, err := canonicalRoot(req.Root)
	if err != nil {
		return model.Channel{}, false, err
	}
	mode := req.DispatchMode
	if mode == "" {
		mode = model.DispatchManual
	}
	if _, err := model.ParseDispatchMode(mode.String()); err != nil {
		return model.Channel{}, false, err
	}
	return c.store.CreateChannel(ctx, store.CreateChannelRequest{
		Name:         req.Name,
		Root:         root,
		DispatchMode: mode,
		Key:          req.Key,
	})
}

// ListChannels returns every registered channel.
func (c *Coordinator) ListChannels(ctx context.Context) ([]model.Channel, error) {
	return c.store.ListChannels(ctx)
}

// Channel resolves a channel by ID or by name.
//
// Both spellings are accepted because a human types a name and a client
// follows an ID, and forcing the caller to know which it holds would push a
// lookup into every client. A value that parses as a UUIDv7 is treated as an
// ID; the name grammar excludes that shape, so the two cannot collide.
func (c *Coordinator) Channel(ctx context.Context, ref string) (model.Channel, error) {
	if id, err := model.ParseID(ref); err == nil {
		return c.store.Channel(ctx, id)
	}
	name, err := model.ParseName("channel", ref)
	if err != nil {
		return model.Channel{}, err
	}
	return c.store.ChannelByName(ctx, name)
}

// HistoryPage is one page of channel history.
type HistoryPage struct {
	// Messages are oldest first.
	Messages []model.Message
	// HasMore reports that at least one message older than this page exists.
	HasMore bool
}

// History returns a page of a channel's messages, oldest first, ending before
// beforeSeq. A beforeSeq of zero starts from the newest message.
//
// Two things here are load-bearing, and an earlier review found the code without
// either (B5). The effective limit is decided here and nowhere else: a
// transport that clamped its own copy would disagree with this one the moment
// the cap moved, and a caller asking for more than the cap would be told there
// was no more history when there was. And HasMore comes from reading one
// record past the page rather than from the page being full, because an
// exactly-full final page and a truncated one are otherwise identical.
func (c *Coordinator) History(ctx context.Context, channelID model.ID, beforeSeq int64, limit int) (HistoryPage, error) {
	if limit < 0 {
		return HistoryPage{}, fmt.Errorf("%w: limit must not be negative", ErrInvalidArgument)
	}
	effective := clampLimit(limit)
	messages, err := c.store.History(ctx, channelID, beforeSeq, effective+1)
	if err != nil {
		return HistoryPage{}, err
	}
	if len(messages) > effective {
		// The read is oldest-first, so the lookahead record is the first one.
		return HistoryPage{Messages: messages[1:], HasMore: true}, nil
	}
	return HistoryPage{Messages: messages}, nil
}

// ListJobs returns a channel's jobs, optionally filtered by state.
func (c *Coordinator) ListJobs(ctx context.Context, channelID model.ID, state model.JobState) ([]model.Job, error) {
	if state != "" {
		if _, err := model.ParseJobState(state.String()); err != nil {
			return nil, err
		}
	}
	return c.store.ListJobs(ctx, channelID, state)
}

// ChannelEventsSince returns retained channel events after a durable position.
//
// The channel event stream is the message log: the design defines messages as the
// channel's ordered human, agent, and system events, so a job transition that
// a watcher should see arrives as a system message with its own sequence
// rather than through a parallel channel that could reorder against it.
func (c *Coordinator) ChannelEventsSince(ctx context.Context, channelID model.ID, afterSeq int64, limit int) ([]model.Message, error) {
	if afterSeq < 0 {
		return nil, fmt.Errorf("%w: cursor must not be negative", ErrInvalidArgument)
	}
	return c.store.MessagesSince(ctx, channelID, afterSeq, clampLimit(limit))
}

// Subscribe returns a wake-up channel that signals when a channel may have new
// events, plus the function that releases the subscription.
//
// See broker for why this carries no payload.
func (c *Coordinator) Subscribe(channelID model.ID) (<-chan struct{}, func()) {
	return c.events.subscribe(channelID)
}

// Notify wakes every watcher of a channel. Writers call it after their
// transaction commits, never before: the design requires an event to be committed
// before it is published, and a watcher woken early would simply read nothing
// and go back to waiting, which is harmless but pointless.
func (c *Coordinator) Notify(channelID model.ID) { c.events.notify(channelID) }

// TokenRotation is the audit-safe outcome of a rotation. It carries the new
// generation and never the token: the operator reads the new value from the
// token file, which is the only place it exists.
type TokenRotation struct {
	Generation uint64
	TokenPath  string
	// DurabilityWarning is non-nil when the rotation took effect but could not
	// be confirmed durable. The rotation is not in doubt; its survival across a
	// power failure is. The operator is told rather than left to find out.
	DurabilityWarning error
}

// RotateToken installs a new owner token and invalidates the old one.
func (c *Coordinator) RotateToken(ctx context.Context) (TokenRotation, error) {
	if err := ctx.Err(); err != nil {
		return TokenRotation{}, err
	}
	rotation, err := c.owner.Rotate()
	if err != nil {
		return TokenRotation{}, err
	}
	return TokenRotation{
		Generation:        rotation.Generation,
		TokenPath:         c.paths.Token,
		DurabilityWarning: rotation.DurabilityWarning,
	}, nil
}

// RequestStop asks the coordinator to shut down.
//
// It returns as soon as shutdown is requested rather than waiting for it, so
// the caller can answer at all: the daemon closes its listener the moment the
// stop channel fires, and http.Server.Shutdown then waits for handlers already
// running — including this one. A coordinator built without a stop hook reports
// that plainly instead of returning success and continuing to run.
func (c *Coordinator) RequestStop(context.Context) error {
	if c.stop == nil {
		return fmt.Errorf("%w: this coordinator cannot be stopped through the API", ErrUnavailable)
	}
	c.stop()
	return nil
}

// LogPath returns the coordinator log file, or "" when logging to a file is
// not configured.
func (c *Coordinator) LogPath() string { return c.logPath }

// Page-size bounds for every paged read. They are package constants rather
// than per-call literals because the transport must not hold a second copy:
// see History for what a disagreement between the two costs.
const (
	defaultLimit = 50
	maxLimit     = 500
)

func clampLimit(limit int) int {
	if limit <= 0 {
		return defaultLimit
	}
	return min(limit, maxLimit)
}

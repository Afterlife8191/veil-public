// Package httpapi serves Veil v2's `/v1` contract over the coordinator's
// private Unix socket.
//
// It is transport only. Handlers decode a request, call one service use case,
// and encode the result; no business rule, no SQL, and no policy decision
// lives here (the plan: httpapi depends on service interfaces, never on
// concrete repositories).
//
// The wire types are defined in this package rather than reused from model.
// `/v1` is a versioned contract that the Phase 2 TUI and Phase 3 GUI will hold
// Veil to, while the domain model is expected to keep changing underneath it.
// Encoding model records directly would make every field rename a silent
// breaking change to clients.
package httpapi

import (
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/service"
)

// Class is a route's authorization class. the design declares the Phase 1 classes
// exhaustive, so this type has exactly two values and no default: a route with
// no class is a programming error the router refuses to serve, rather than a
// route that quietly ends up public.
type Class string

const (
	// ClassLocal is the design's "unauthenticated-local": readiness and protocol
	// negotiation only, revealing no project, channel, binding, job, path, or
	// configuration data.
	ClassLocal Class = "unauthenticated-local"
	// ClassOwner requires the owner bearer token. Every read, stream, and
	// mutation that touches project data is in this class.
	ClassOwner Class = "owner"
)

// Replay is a route's idempotency contract.
//
// The class is decided by where the effect lands, not by the HTTP verb. That
// is the whole point: replay can only be exact when the result record and the
// effect commit together, which is true of a SQLite write and of nothing else
// the coordinator does.
type Replay string

const (
	// ReplayDurable is a mutation whose effect is a SQLite write. The store
	// records the result in the same transaction, so the route requires an
	// Idempotency-Key and a repeat returns the original result byte for byte.
	ReplayDurable Replay = "durable-replay"
	// ReplayControl is a mutation whose effect is outside the database —
	// daemon lifetime, or the owner token file. A rename cannot enlist in a
	// SQLite transaction, so no record can sit on the same side of a crash as
	// the effect it describes. These routes promise no replay, reject the key
	// rather than accept a header they will not honour, and are repeat-safe
	// instead: each states what a repeat does.
	ReplayControl Replay = "control-plane"
	// ReplayNone is a route with no mutation to replay. It rejects the key for
	// the same reason: the header is honoured only where it is required.
	ReplayNone Replay = "none"
)

// Route is one served endpoint with its declared authorization and replay
// classes.
//
// Both are data rather than decisions made inside each handler, so the
// authorization matrix and the replay contract can be tested by enumerating
// this table instead of by remembering to write a test per endpoint. A route
// missing either class fails at construction; a route missing a test fails the
// conformance walk.
type Route struct {
	Method  string
	Pattern string
	Class   Class
	Replay  Replay
	// Stream marks a long-lived server-sent-event response.
	Stream bool

	handler http.HandlerFunc
}

// Mutates reports whether the route changes state, in either replay class.
func (r Route) Mutates() bool { return r.Replay == ReplayDurable || r.Replay == ReplayControl }

// Options configure a Server.
type Options struct {
	// Service is the use-case layer. Required.
	Service *service.Coordinator
	// Logger receives coordinator-side diagnostics. Defaults to a discarding
	// logger so tests are quiet.
	Logger *slog.Logger
	// MaxRequestBytes caps a request body. Zero uses the default.
	MaxRequestBytes int64
	// StreamHeartbeat is how often an idle event stream emits a comment to
	// keep the connection and any intermediary alive. Zero uses the default.
	StreamHeartbeat time.Duration
	// StreamPoll bounds how long a stream waits before re-reading the store
	// even without a notification. It is a safety net, not the delivery
	// mechanism: see the broker in package service.
	StreamPoll time.Duration
	// StreamWriteTimeout bounds one write to a stream client. A client slower
	// than this is disconnected rather than buffered.
	StreamWriteTimeout time.Duration
}

// Defaults for Options.
const (
	defaultMaxRequestBytes    = 1 << 20 // 1 MiB
	defaultStreamHeartbeat    = 15 * time.Second
	defaultStreamPoll         = 30 * time.Second
	defaultStreamWriteTimeout = 10 * time.Second
)

// Server serves /v1.
type Server struct {
	svc  *service.Coordinator
	log  *slog.Logger
	opts Options

	routes []Route
	mux    *http.ServeMux
}

// New builds the API server.
func New(opts Options) (*Server, error) {
	if opts.Service == nil {
		return nil, errInvalid("httpapi requires a service")
	}
	if opts.Logger == nil {
		opts.Logger = slog.New(slog.DiscardHandler)
	}
	if opts.MaxRequestBytes <= 0 {
		opts.MaxRequestBytes = defaultMaxRequestBytes
	}
	if opts.StreamHeartbeat <= 0 {
		opts.StreamHeartbeat = defaultStreamHeartbeat
	}
	if opts.StreamPoll <= 0 {
		opts.StreamPoll = defaultStreamPoll
	}
	if opts.StreamWriteTimeout <= 0 {
		opts.StreamWriteTimeout = defaultStreamWriteTimeout
	}

	s := &Server{svc: opts.Service, log: opts.Logger, opts: opts}
	s.routes = s.buildRoutes()
	if err := s.install(); err != nil {
		return nil, err
	}
	return s, nil
}

// Routes returns the served route table. It is exported so the authorization
// matrix test can enumerate the real thing rather than a copy that drifts.
func (s *Server) Routes() []Route { return slices.Clone(s.routes) }

// buildRoutes declares the complete /v1 surface.
//
// Every route declares an authorization class and a replay class, and the
// conformance walk enumerates this table: a route cannot be added without
// proving both.
func (s *Server) buildRoutes() []Route {
	return []Route{
		{Method: "GET", Pattern: "/v1/health", Class: ClassLocal, Replay: ReplayNone, handler: s.handleHealth},
		{Method: "GET", Pattern: "/v1/version", Class: ClassLocal, Replay: ReplayNone, handler: s.handleVersion},

		{Method: "GET", Pattern: "/v1/status", Class: ClassOwner, Replay: ReplayNone, handler: s.handleStatus},

		{Method: "POST", Pattern: "/v1/daemon/stop", Class: ClassOwner, Replay: ReplayControl, handler: s.handleStop},
		{Method: "GET", Pattern: "/v1/daemon/logs", Class: ClassOwner, Replay: ReplayNone, handler: s.handleLogs},
		{Method: "POST", Pattern: "/v1/daemon/rotate-token", Class: ClassOwner, Replay: ReplayControl, handler: s.handleRotateToken},

		{Method: "GET", Pattern: "/v1/channels", Class: ClassOwner, Replay: ReplayNone, handler: s.handleListChannels},
		{Method: "POST", Pattern: "/v1/channels", Class: ClassOwner, Replay: ReplayDurable, handler: s.handleCreateChannel},
		{Method: "GET", Pattern: "/v1/channels/{ref}", Class: ClassOwner, Replay: ReplayNone, handler: s.handleGetChannel},
		{Method: "GET", Pattern: "/v1/channels/{ref}/messages", Class: ClassOwner, Replay: ReplayNone, handler: s.handleHistory},
		{Method: "GET", Pattern: "/v1/channels/{ref}/events", Class: ClassOwner, Replay: ReplayNone, Stream: true, handler: s.handleChannelEvents},
		{Method: "GET", Pattern: "/v1/channels/{ref}/jobs", Class: ClassOwner, Replay: ReplayNone, handler: s.handleListJobs},

		{Method: "POST", Pattern: "/v1/channels/{ref}/messages", Class: ClassOwner, Replay: ReplayDurable, handler: s.handleSay},
		{Method: "POST", Pattern: "/v1/channels/{ref}/dispatch-mode", Class: ClassOwner, Replay: ReplayDurable, handler: s.handleDispatchMode},
		{Method: "POST", Pattern: "/v1/channels/{ref}/lifecycle", Class: ClassOwner, Replay: ReplayDurable, handler: s.handleLifecycle},
		{Method: "GET", Pattern: "/v1/channels/{ref}/findings", Class: ClassOwner, Replay: ReplayNone, handler: s.handleFindings},

		{Method: "GET", Pattern: "/v1/channels/{ref}/agents", Class: ClassOwner, Replay: ReplayNone, handler: s.handleListAgents},
		{Method: "POST", Pattern: "/v1/channels/{ref}/agents", Class: ClassOwner, Replay: ReplayDurable, handler: s.handleAddAgent},
		{Method: "GET", Pattern: "/v1/channels/{ref}/agents/{role}", Class: ClassOwner, Replay: ReplayNone, handler: s.handleAgentStatus},
		{Method: "POST", Pattern: "/v1/channels/{ref}/agents/{role}/config", Class: ClassOwner, Replay: ReplayDurable, handler: s.handleSetAgentConfig},
		{Method: "POST", Pattern: "/v1/channels/{ref}/agents/{role}/instructions", Class: ClassOwner, Replay: ReplayDurable, handler: s.handleSetInstructions},
		{Method: "POST", Pattern: "/v1/channels/{ref}/agents/{role}/enabled", Class: ClassOwner, Replay: ReplayDurable, handler: s.handleSetAgentEnabled},

		{Method: "GET", Pattern: "/v1/channels/{ref}/handoffs", Class: ClassOwner, Replay: ReplayNone, handler: s.handleListHandoffs},
		{Method: "POST", Pattern: "/v1/channels/{ref}/handoffs", Class: ClassOwner, Replay: ReplayDurable, handler: s.handleSetHandoff},

		// Job lifecycle actions are addressed globally rather than under their
		// channel. A job ID already identifies exactly one job, so a channel
		// segment would be a second, redundant way to be wrong — a client could
		// name a channel the job does not belong to, and the route would have
		// to decide whether that is a 404 or a 409 for no benefit.
		//
		// Every one of them is durable-replay: the effect is a SQLite write in
		// each case, including cancel, whose effect on an already-running turn
		// is the audited record of the owner's request (the design, store.CancelJob).
		{Method: "GET", Pattern: "/v1/jobs/{id}", Class: ClassOwner, Replay: ReplayNone, handler: s.handleGetJob},
		{Method: "POST", Pattern: "/v1/jobs/{id}/approve", Class: ClassOwner, Replay: ReplayDurable, handler: s.handleApproveJob},
		{Method: "POST", Pattern: "/v1/jobs/{id}/reject", Class: ClassOwner, Replay: ReplayDurable, handler: s.handleRejectJob},
		{Method: "POST", Pattern: "/v1/jobs/{id}/retry", Class: ClassOwner, Replay: ReplayDurable, handler: s.handleRetryJob},
		{Method: "POST", Pattern: "/v1/jobs/{id}/cancel", Class: ClassOwner, Replay: ReplayDurable, handler: s.handleCancelJob},
		{Method: "POST", Pattern: "/v1/jobs/{id}/override", Class: ClassOwner, Replay: ReplayDurable, handler: s.handleOverrideJob},
	}
}

// install wires the route table into a mux.
//
// Methods are dispatched here rather than through ServeMux's method patterns
// so that a wrong method produces the same JSON envelope as everything else.
// A client that has to parse one error shape for our failures and Go's plain
// text for the mux's does not have a stable error contract.
func (s *Server) install() error {
	byPattern := map[string][]Route{}
	for _, rt := range s.routes {
		where := "route " + rt.Method + " " + rt.Pattern
		switch rt.Class {
		case ClassLocal, ClassOwner:
		default:
			return errInvalid(where + " has no authorization class")
		}
		switch rt.Replay {
		case ReplayDurable, ReplayControl, ReplayNone:
		default:
			return errInvalid(where + " has no replay class")
		}
		if rt.Class == ClassLocal && (rt.Mutates() || rt.Stream) {
			// An unauthenticated-local route may only answer readiness and
			// version. Anything that mutates or streams is project data by
			// definition, so this combination is a mistake, not a policy.
			return errInvalid(where + " cannot be unauthenticated and mutating or streaming")
		}
		if rt.Stream && rt.Mutates() {
			return errInvalid(where + " cannot both stream and mutate")
		}
		byPattern[rt.Pattern] = append(byPattern[rt.Pattern], rt)
	}

	mux := http.NewServeMux()
	for pattern, routes := range byPattern {
		mux.Handle(pattern, s.dispatch(routes))
	}
	mux.Handle("/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, APIError{
			Code:    CodeNotFound,
			Message: "no such endpoint",
			Details: map[string]string{"path": r.URL.Path},
		})
	}))
	s.mux = mux
	return nil
}

// dispatch selects the route for the request method and applies its class.
func (s *Server) dispatch(routes []Route) http.Handler {
	allowed := make([]string, 0, len(routes))
	for _, rt := range routes {
		allowed = append(allowed, rt.Method)
	}
	slices.Sort(allowed)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for _, rt := range routes {
			if r.Method != rt.Method {
				continue
			}
			h := rt.handler
			// The replay class, not the verb, decides what the header means.
			if rt.Replay == ReplayDurable {
				h = s.withIdempotencyKey(h)
			} else {
				h = s.rejectIdempotencyKey(h)
			}
			if rt.Class == ClassOwner {
				h = s.requireOwner(h)
			}
			h(w, r)
			return
		}
		w.Header().Set("Allow", strings.Join(allowed, ", "))
		writeError(w, http.StatusMethodNotAllowed, APIError{
			Code:    CodeMethodNotAllowed,
			Message: "method " + r.Method + " is not allowed on this endpoint",
		})
	})
}

// ServeHTTP serves one request.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// A panic in a handler must not take the coordinator down: the daemon owns
	// live provider work, and losing it to a nil map in a rendering path would
	// be a far worse outcome than one failed request.
	defer func() {
		if v := recover(); v != nil {
			ref := s.logPanic(r, v)
			writeError(w, http.StatusInternalServerError, APIError{
				Code:    CodeInternal,
				Message: "internal error",
				Details: map[string]string{"ref": ref},
			})
		}
	}()
	r.Body = http.MaxBytesReader(w, r.Body, s.opts.MaxRequestBytes)
	s.mux.ServeHTTP(w, r)
}

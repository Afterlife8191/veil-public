// Package daemon owns the coordinator process: the single-instance lock, the
// private Unix socket, the serve loop, and the shutdown sequence.
//
// It is the composition root for the v2 coordinator. Everything below it
// (store, auth, service, httpapi) is independently testable and knows nothing
// about process lifetime; everything above it (client, CLI) reaches the
// coordinator only through the socket.
//
// Package placement note: the plan does not name this package, for the same
// reason it does not name paths or auth — the target list names the domain
// layers. Process lifetime cannot live in httpapi without making the API
// package own a lock file, nor in service without making a use case own a
// listener.
package daemon

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/auth"
	"github.com/Afterlife8191/veil-public/internal/coordinator/httpapi"
	"github.com/Afterlife8191/veil-public/internal/coordinator/paths"
	"github.com/Afterlife8191/veil-public/internal/coordinator/service"
	"github.com/Afterlife8191/veil-public/internal/coordinator/store"
)

// ErrAlreadyRunning reports a state directory whose coordinator lock is held.
//
// the design fixes the wording of the operator-facing message: a losing start
// reports "coordinator already running" and changes nothing.
var ErrAlreadyRunning = errors.New("coordinator already running")

// defaultShutdownGrace bounds how long a graceful stop waits for in-flight
// requests before closing them hard.
//
// Note what this costs today, because the comment here used to claim the
// opposite: http.Server.Shutdown does *not* cancel active request contexts, and
// nothing else does either, so an open event stream never becomes idle and
// every shutdown with a watcher attached waits out this whole period before
// Close() ends it. The stream is not lost — its cursor is durable — but `veil
// daemon stop` takes ten seconds whenever anyone is watching a channel.
// Cancelling stream contexts at shutdown (Server.RegisterOnShutdown, or a
// shutdown signal the stream handler selects on) would make it prompt; that is
// a behaviour change beyond an earlier review's scope and is flagged there rather
// than taken silently.
const defaultShutdownGrace = 10 * time.Second

// Options configure a coordinator process.
type Options struct {
	// Paths are the resolved storage locations. The zero value resolves them
	// from the environment.
	Paths paths.Paths
	// Logger receives coordinator diagnostics. Nil logs to the state
	// directory's log file.
	Logger *slog.Logger
	// Ready, if non-nil, is closed once the coordinator is serving. It is how
	// an in-process caller waits for readiness; a spawned child uses the
	// readiness pipe instead.
	Ready chan<- struct{}
	// ReadyFile, if non-nil, receives one readiness line and is then closed.
	// `daemon start` passes the write end of a pipe here.
	ReadyFile *os.File
	// API overrides the HTTP layer's tuning, for tests.
	API httpapi.Options
	// ShutdownGrace bounds the graceful stop. Zero uses defaultShutdownGrace.
	// It is settable so a test that deliberately holds shutdown open with a
	// live stream does not have to spend the production ceiling to do it.
	ShutdownGrace time.Duration
}

// Coordinator is a running coordinator process.
type Coordinator struct {
	opts     Options
	log      *slog.Logger
	paths    paths.Paths
	lock     *os.File
	store    *store.Store
	owner    *auth.Owner
	listener net.Listener
	server   *http.Server
	logFile  *os.File

	// ownsSocket records that this coordinator bound the socket and is
	// therefore the process allowed to unlink it. Teardown runs on every
	// failed start too, including one that lost the lock race, and a loser
	// that removed the socket would cut off the winner's clients.
	ownsSocket bool

	// stopOnce guards the shutdown request, which can arrive from the API, a
	// signal, and a context cancellation at the same time.
	stopOnce sync.Once
	stopping chan struct{}
}

// Run starts a coordinator and serves until ctx is cancelled or the API is
// asked to stop. It returns after the shutdown sequence completes.
//
// The startup order is load-bearing and matches the design: take the lock first, so
// that stale-socket cleanup and every subsequent step happen under proven
// mutual exclusion. Doing it the other way round would let a losing coordinator
// unlink a live coordinator's socket before discovering it had lost.
func Run(ctx context.Context, opts Options) error {
	c := &Coordinator{opts: opts, stopping: make(chan struct{})}
	if err := c.setup(ctx); err != nil {
		c.reportStartupFailure(err)
		c.teardown()
		return err
	}
	defer c.teardown()

	err := c.serve(ctx)
	if err != nil {
		// Returning it is not enough for a detached coordinator: this process
		// has no standard error, so the log is where the reason has to land.
		c.log.Error("coordinator stopped with an error", "err", err)
	}
	return err
}

// reportStartupFailure makes a failed detached start diagnosable.
//
// `daemon start` detaches the child's standard streams, so an error returned
// from setup reached nobody: the parent saw EOF on the readiness pipe and
// pointed the operator at a log the failure had never been written to (the daemon layer
// review B4). Both destinations are used because they are unavailable at
// different times — the log does not exist until openLog succeeds, and the
// pipe exists only for a child that `daemon start` spawned.
func (c *Coordinator) reportStartupFailure(err error) {
	if c.log != nil {
		c.log.Error("coordinator failed to start", "err", err)
	}
	if c.opts.ReadyFile != nil {
		writeFailure(c.opts.ReadyFile, err)
		c.opts.ReadyFile = nil
	}
}

func (c *Coordinator) setup(ctx context.Context) error {
	if c.opts.Paths == (paths.Paths{}) {
		p, err := paths.Resolve()
		if err != nil {
			return err
		}
		c.opts.Paths = p
	}
	c.paths = c.opts.Paths

	if err := c.paths.EnsureStateDir(); err != nil {
		return err
	}
	if err := c.paths.EnsureRuntimeDir(); err != nil {
		return err
	}
	if err := c.openLog(); err != nil {
		return err
	}

	// The lock comes before the database and before the socket. Everything
	// after this point may assume no other coordinator owns this state
	// directory.
	if err := c.acquireLock(); err != nil {
		return err
	}

	st, err := store.OpenWith(ctx, store.Options{Path: c.paths.DB})
	if err != nil {
		return err
	}
	c.store = st
	if backup := st.BackupPath(); backup != "" {
		c.log.Info("database migrated", "backup", backup)
	}

	owner, err := auth.LoadOrCreate(c.paths.Token)
	if err != nil {
		return err
	}
	c.owner = owner

	// No Dispatcher, and that is a decision rather than an omission.
	//
	// The scheduler proves the whole job lifecycle against the deterministic
	// fake adapter, but the real Claude and Codex adapters do not exist yet.
	// Starting a scheduler here with an empty provider
	// registry would be actively worse than not starting one: it would claim
	// every queued job, fail to resolve an adapter, and record the job failed.
	// Work that stays queued survives until the adapters arrive; work marked
	// failed does not.
	//
	// Everything else the milestone added is live — the job lifecycle routes,
	// their audit trail, and the owner actions — so a coordinator running this
	// binary can inspect, approve, reject, retry, cancel, and override work. It
	// simply does not execute it yet.
	svc, err := service.New(service.Options{
		Store:     st,
		Owner:     owner,
		Paths:     c.paths,
		Stop:      c.requestStop,
		LogPath:   c.paths.LogFile(),
		StartedAt: time.Now(),
	})
	if err != nil {
		return err
	}

	apiOpts := c.opts.API
	apiOpts.Service = svc
	apiOpts.Logger = c.log
	api, err := httpapi.New(apiOpts)
	if err != nil {
		return err
	}

	ln, err := c.listen()
	if err != nil {
		return err
	}
	c.listener = ln
	c.ownsSocket = true
	c.server = &http.Server{
		Handler: api,
		// No ReadTimeout or WriteTimeout: an event stream is a legitimate
		// response that never ends, and a server-wide write timeout would cut
		// one off on a schedule. Per-write deadlines inside the stream handler
		// provide the backpressure bound instead.
		ReadHeaderTimeout: 10 * time.Second,
		ErrorLog:          slog.NewLogLogger(c.log.Handler(), slog.LevelDebug),
	}
	return nil
}

// serve accepts connections until shutdown is requested.
func (c *Coordinator) serve(ctx context.Context) error {
	served := make(chan error, 1)
	go func() {
		err := c.server.Serve(c.listener)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		served <- err
	}()

	c.log.Info("coordinator ready",
		"socket", c.paths.Socket, "database", c.store.Path(), "pid", os.Getpid())
	c.signalReady()

	select {
	case err := <-served:
		// The listener failed on its own; there is nothing to shut down.
		return err
	case <-ctx.Done():
		c.log.Info("coordinator stopping", "reason", "context cancelled")
	case <-c.stopping:
		c.log.Info("coordinator stopping", "reason", "stop requested")
	}

	grace := c.opts.ShutdownGrace
	if grace <= 0 {
		grace = defaultShutdownGrace
	}
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), grace)
	defer cancel()
	if err := c.server.Shutdown(shutdownCtx); err != nil {
		// A stream that outlives the grace period is closed hard below. Say so
		// rather than reporting a clean stop.
		c.log.Warn("graceful shutdown incomplete", "err", err)
		_ = c.server.Close()
	}
	return <-served
}

// requestStop asks the serve loop to shut down. It is safe to call from a
// request handler, from a signal handler, and more than once.
func (c *Coordinator) requestStop() {
	c.stopOnce.Do(func() { close(c.stopping) })
}

// signalReady announces that the coordinator is serving.
func (c *Coordinator) signalReady() {
	if c.opts.Ready != nil {
		close(c.opts.Ready)
	}
	if c.opts.ReadyFile != nil {
		writeReady(c.opts.ReadyFile)
		c.opts.ReadyFile = nil
	}
}

// teardown reverses setup, in the reverse order, tolerating partial startup.
//
// The socket is unlinked before the lock is released. A coordinator that
// released the lock first would let the next one in while its own socket file
// still sat in the runtime directory, and that next coordinator would have to
// decide whether a socket it can still connect to is stale.
//
// Every step is conditional on that step having succeeded, because this also
// runs for a start that failed partway — including one that lost the lock to a
// coordinator that is serving right now.
func (c *Coordinator) teardown() {
	if c.listener != nil {
		_ = c.listener.Close()
	}
	if c.store != nil {
		if err := c.store.Close(); err != nil {
			c.log.Warn("closing the database failed", "err", err)
		}
	}
	c.removeSocket()
	if c.lock != nil {
		_ = unlockFile(c.lock)
		_ = c.lock.Close()
	}
	if c.logFile != nil {
		_ = c.logFile.Close()
	}
}

// acquireLock takes the state-directory lock for the process lifetime.
func (c *Coordinator) acquireLock() error {
	f, err := os.OpenFile(c.paths.Lock, os.O_RDWR|os.O_CREATE, paths.FileMode)
	if err != nil {
		return fmt.Errorf("open coordinator lock: %w", err)
	}
	// The lock file is created honoring the umask, so tighten it the same way
	// the database and token are tightened. It holds no secret, but a
	// world-writable lock file in the state directory is a permission this
	// directory does not otherwise grant.
	if err := paths.TightenPrivateFile(c.paths.Lock); err != nil {
		f.Close()
		return err
	}

	held, err := lockExclusive(f)
	if err != nil {
		f.Close()
		return fmt.Errorf("lock %s: %w", c.paths.Lock, err)
	}
	if !held {
		f.Close()
		return fmt.Errorf("%w (state directory %s)", ErrAlreadyRunning, c.paths.StateDir)
	}
	c.lock = f
	return nil
}

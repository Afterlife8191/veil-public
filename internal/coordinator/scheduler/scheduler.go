// Package scheduler runs the job lifecycle: it claims queued work, drives one
// provider turn per binding, and commits what that turn produced.
//
// It is the layer that makes a mention execute. The domain layer leaves a
// mention creating a durable job that stops at queued; everything between it and the
// agent's reply happens here.
//
// Two properties shape the design and are worth stating before the code.
//
// The scheduler owns no invariant. Every rule about what may run — one active
// job per binding, priority and FIFO order, pause, budget, approval — is
// decided inside a store transaction, because a rule enforced by the scheduler
// would be a rule that two schedulers, or one scheduler and one API call, could
// disagree about. What the scheduler owns is sequencing and process
// supervision, and its correctness argument is that it can be wrong about the
// queue without being able to corrupt it.
//
// The unit of work is RunOnce, not the loop. One claim, one turn, one commit,
// synchronously — so a test can drive the entire lifecycle without waiting for
// a goroutine to notice something. The background loop is a thin driver over
// it. That split is what keeps the scheduler tests deterministic (the plan
// tests) rather than timing-dependent.
package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/policy"
	"github.com/Afterlife8191/veil-public/internal/coordinator/provider"
	"github.com/Afterlife8191/veil-public/internal/coordinator/store"
)

// ErrNotRunning reports an operation that needs a started scheduler.
var ErrNotRunning = errors.New("scheduler is not running")

// Options configure a Scheduler.
type Options struct {
	// Store is the open database. Required.
	Store *store.Store
	// Adapters resolves a binding's provider to its adapter. Required.
	//
	// It is consulted per turn rather than cached per binding, so an adapter
	// disabled after a failed capability probe takes effect on the next turn
	// rather than the next coordinator start.
	Adapters provider.Registry
	// Gate scans provider output before it is persisted. Required: the design makes
	// the agent-output half of the pre-persistence gate mandatory, and a nil
	// gate would be a coordinator that silently stores whatever a provider
	// emitted.
	Gate *policy.Gate
	// Limits are the Veil-side per-turn resource bounds handed to adapters.
	Limits provider.Limits
	// Notify wakes channel watchers after a commit. Optional.
	Notify func(channelID model.ID)
	// PollInterval bounds how long a runner waits before re-examining a binding
	// whose work was deferred. A budget throttle and a channel pause both clear
	// without anything calling Wake, so a runner that only ever woke on demand
	// would hold that work until the next unrelated event.
	PollInterval time.Duration
	// Log receives scheduler diagnostics. Optional.
	Log *slog.Logger
}

const defaultPollInterval = 5 * time.Second

// Scheduler claims and executes queued work.
type Scheduler struct {
	opts Options
	log  *slog.Logger

	mu sync.Mutex
	// runners is one driver goroutine per binding. Two runners for one binding
	// would still be safe — the store's compare-and-set claim and its
	// one-active-job index see to that — but they would race for the same slot
	// and produce nothing but wasted transactions.
	runners map[model.ID]*runner
	// workers caches one adapter worker per binding, which is what makes a warm
	// transport warm: the session actor survives between turns.
	workers map[model.ID]*boundWorker
	// active tracks the in-flight turn per job so a cancel can interrupt it,
	// and byBinding the same turn per binding so an adapter event can find the
	// attempt it belongs to. Two maps over one value rather than a scan: both
	// lookups are on the hot path, and a worker outlives the turns it runs, so
	// neither key can be derived from the other.
	active    map[model.ID]*inflight
	byBinding map[model.ID]*inflight

	lifetime context.Context
	stopAll  context.CancelFunc
	// draining stops new claims while in-flight turns finish.
	draining bool
	wg       sync.WaitGroup
}

// boundWorker is one adapter worker together with the configuration revision it
// was started under.
//
// The revision is held because the design restarts the worker when binding
// configuration changes: a worker still running under the superseded revision
// would apply the wrong model, tools, or permission profile to the next turn,
// and acceptance scenario 25 requires that no job observes a partial
// configuration.
type boundWorker struct {
	worker   provider.Worker
	revision model.ID
	adapter  provider.Adapter
	// version is the provider version the probe reported when this worker
	// started. It is recorded on every attempt the worker runs, so an audit can
	// tell which build produced a result after an upgrade.
	version string
}

// inflight is one running turn, with the handle that interrupts it.
type inflight struct {
	bindingID model.ID
	attemptID model.ID
	cancel    context.CancelFunc
	worker    provider.Worker
	adapter   provider.Adapter
}

// New builds a Scheduler.
func New(opts Options) (*Scheduler, error) {
	switch {
	case opts.Store == nil:
		return nil, fmt.Errorf("%w: scheduler requires a store", store.ErrConflict)
	case opts.Adapters == nil:
		return nil, fmt.Errorf("%w: scheduler requires a provider registry", store.ErrConflict)
	case opts.Gate == nil:
		// A nil gate would mean provider output reaching SQLite unscanned,
		// which is the one failure the design exists to prevent. Defaulting to a
		// permissive gate would make that failure quiet.
		return nil, fmt.Errorf("%w: scheduler requires a content gate", store.ErrConflict)
	}
	if opts.PollInterval <= 0 {
		opts.PollInterval = defaultPollInterval
	}
	if opts.Log == nil {
		opts.Log = slog.New(slog.DiscardHandler)
	}
	return &Scheduler{
		opts:      opts,
		log:       opts.Log,
		runners:   map[model.ID]*runner{},
		workers:   map[model.ID]*boundWorker{},
		active:    map[model.ID]*inflight{},
		byBinding: map[model.ID]*inflight{},
	}, nil
}

// runner drives one binding.
type runner struct {
	bindingID model.ID
	// wake is buffered to one: a wake that arrives while a turn is running is
	// remembered, and ten of them collapse into one pass. Missing a wake would
	// strand work; queueing them would make the loop run once per notification
	// rather than once per state change.
	wake chan struct{}
}

// Start begins claiming work.
//
// Existing queued work is picked up here rather than waiting for a Wake: a
// coordinator that restarted with jobs already queued must resume them, and
// the design requires queued jobs to retain their order across a restart.
func (s *Scheduler) Start(ctx context.Context) error {
	s.mu.Lock()
	if s.lifetime != nil {
		s.mu.Unlock()
		return fmt.Errorf("%w: scheduler is already running", store.ErrConflict)
	}
	s.lifetime, s.stopAll = context.WithCancel(context.WithoutCancel(ctx))
	s.draining = false
	s.mu.Unlock()

	bindings, err := s.dispatchableBindings(ctx)
	if err != nil {
		return err
	}
	for _, b := range bindings {
		s.Wake(b)
	}
	return nil
}

// Wake asks the binding's runner to look for work, starting one if needed.
//
// Callers signal after anything that could make work runnable: a new mention, an
// approval, an override, a resume, a re-enable. Over-signalling is free; the
// runner finds nothing and goes back to waiting.
func (s *Scheduler) Wake(bindingID model.ID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lifetime == nil || s.draining {
		return
	}
	r, ok := s.runners[bindingID]
	if !ok {
		r = &runner{bindingID: bindingID, wake: make(chan struct{}, 1)}
		s.runners[bindingID] = r
		s.wg.Add(1)
		go s.run(s.lifetime, r)
	}
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// WakeChannel wakes every binding in a channel.
func (s *Scheduler) WakeChannel(ctx context.Context, channelID model.ID) {
	bindings, err := s.opts.Store.ListBindings(ctx, channelID)
	if err != nil {
		s.log.Warn("scheduler: list bindings", "channel", channelID, "error", err)
		return
	}
	for _, b := range bindings {
		if b.Enabled {
			s.Wake(b.ID)
		}
	}
}

// run is one binding's driver loop.
func (s *Scheduler) run(ctx context.Context, r *runner) {
	defer s.wg.Done()
	ticker := time.NewTicker(s.opts.PollInterval)
	defer ticker.Stop()

	for {
		// Drain everything runnable before waiting again. A binding with three
		// queued jobs must not need three wakes to run them.
		for {
			if ctx.Err() != nil || s.isDraining() {
				return
			}
			step, err := s.RunOnce(ctx, r.bindingID)
			if err != nil {
				// A failure here is about this binding, not the coordinator.
				// Logging and backing off to the next tick keeps one broken
				// binding from spinning and keeps every other binding running.
				s.log.Warn("scheduler: run", "binding", r.bindingID, "error", err)
				break
			}
			if !step.Ran {
				break
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-r.wake:
		case <-ticker.C:
		}
	}
}

func (s *Scheduler) isDraining() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.draining
}

// Stop shuts the scheduler down and waits for in-flight turns.
//
// The shutdown is deterministic in the sense the plan asks for:
// claiming stops immediately, so no new turn can begin after Stop is called,
// and then it waits. What happens next depends on the caller's context, and the
// difference is honest rather than convenient:
//
// - If the turns finish before ctx does, they commit normally. Nothing is
// lost and no job is left mid-flight.
// - If ctx expires first, each in-flight turn is interrupted and its attempt
// is recorded interrupted. That is the truthful state: Veil stopped
// while a provider was working, so it cannot promise the turn's side
// effects did or did not happen, and the design forbids resolving that by
// replaying.
//
// Stop is idempotent and safe to call on a scheduler that never started.
func (s *Scheduler) Stop(ctx context.Context) error {
	s.mu.Lock()
	if s.lifetime == nil {
		s.mu.Unlock()
		return nil
	}
	s.draining = true
	stopAll := s.stopAll
	s.mu.Unlock()

	// Wake every runner so it observes the drain instead of sleeping out its
	// poll interval. Without this a clean stop would take up to PollInterval
	// for no reason, which is the shape of the shutdown defect the daemon layer recorded as
	// L9.
	s.mu.Lock()
	for _, r := range s.runners {
		select {
		case r.wake <- struct{}{}:
		default:
		}
	}
	s.mu.Unlock()

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	var err error
	select {
	case <-done:
	case <-ctx.Done():
		err = s.interruptAll()
		<-done
	}

	stopAll()
	s.mu.Lock()
	s.stopWorkersLocked()
	s.runners = map[model.ID]*runner{}
	s.lifetime, s.stopAll = nil, nil
	s.mu.Unlock()
	return err
}

// interruptAll cuts every in-flight turn short.
//
// It cancels the turn context and deliberately does not call the adapter's
// CancelTurn. The difference is the outcome each records, and only one of them
// is true here: CancelTurn is the design's owner cancellation, which an adapter
// reports as a cancelled turn, while a shutdown that ran out of time is the design's
// loss of certainty. Recording "cancelled" would tell an operator someone
// asked for this turn to stop, and would make the outcome depend on which of
// two signals the adapter noticed first.
//
// Terminating a surviving provider process group is the supervisor's job.
// Until then a real child outliving a shutdown is
// exactly the uncertainty the design makes recovery block on, which is the honest
// state rather than a gap.
func (s *Scheduler) interruptAll() error {
	s.mu.Lock()
	turns := make([]*inflight, 0, len(s.active))
	for _, t := range s.active {
		turns = append(turns, t)
	}
	s.mu.Unlock()

	for _, t := range turns {
		t.cancel()
	}
	if len(turns) == 0 {
		return nil
	}
	return fmt.Errorf("scheduler: interrupted %d in-flight %s at shutdown",
		len(turns), plural(len(turns), "turn", "turns"))
}

func (s *Scheduler) stopWorkersLocked() {
	for id, bw := range s.workers {
		if err := bw.adapter.StopWorker(context.Background(), bw.worker); err != nil {
			s.log.Warn("scheduler: stop worker", "binding", id, "error", err)
		}
		delete(s.workers, id)
	}
}

// CancelJob interrupts a running turn.
//
// It reports whether a turn was in flight, and that answer decides what the
// caller does next. Cancelling a queued job is a store transition and needs no
// scheduler; cancelling a running one must go through the provider, because the
// turn's own completion is what records the outcome. A caller that transitioned
// the job to cancelled behind a running turn would leave the completion unable
// to commit against a job that had already moved.
func (s *Scheduler) CancelJob(ctx context.Context, jobID model.ID) (bool, error) {
	s.mu.Lock()
	turn, ok := s.active[jobID]
	s.mu.Unlock()
	if !ok {
		return false, nil
	}
	if err := turn.adapter.CancelTurn(ctx, turn.worker); err != nil {
		return true, err
	}
	return true, nil
}

// dispatchableBindings lists every enabled binding across every channel.
func (s *Scheduler) dispatchableBindings(ctx context.Context) ([]model.ID, error) {
	channels, err := s.opts.Store.ListChannels(ctx)
	if err != nil {
		return nil, err
	}
	var out []model.ID
	for _, ch := range channels {
		bindings, err := s.opts.Store.ListBindings(ctx, ch.ID)
		if err != nil {
			return nil, err
		}
		for _, b := range bindings {
			if b.Enabled {
				out = append(out, b.ID)
			}
		}
	}
	return out, nil
}

func (s *Scheduler) notify(channelID model.ID) {
	if s.opts.Notify != nil {
		s.opts.Notify(channelID)
	}
}

func plural(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}

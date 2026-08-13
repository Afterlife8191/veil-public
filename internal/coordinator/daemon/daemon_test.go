package daemon

import (
	"context"
	"errors"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/auth"
	"github.com/Afterlife8191/veil-public/internal/coordinator/client"
	"github.com/Afterlife8191/veil-public/internal/coordinator/httpapi"
	"github.com/Afterlife8191/veil-public/internal/coordinator/paths"
)

// testPaths lays out a private state and runtime directory under t.TempDir().
//
// The socket lives in a short directory of its own: a Unix socket path is
// capped at ~104 bytes, and Go's test temp directories are long enough that
// nesting the runtime directory inside one would fail on path length rather
// than on anything the test is about.
func testPaths(t *testing.T) paths.Paths {
	t.Helper()
	root := t.TempDir()
	state := filepath.Join(root, "state")

	runtime, err := os.MkdirTemp("", "veilrt")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(runtime) })

	p := paths.Paths{
		StateDir:   state,
		ConfigDir:  filepath.Join(root, "config"),
		RuntimeDir: runtime,
		LogDir:     filepath.Join(state, "logs"),
	}
	p.DB = filepath.Join(p.StateDir, "veil.db")
	p.Token = filepath.Join(p.StateDir, "owner.token")
	p.Lock = filepath.Join(p.StateDir, "coordinator.lock")
	p.Socket = filepath.Join(p.RuntimeDir, "veil.sock")
	return p
}

// running is a coordinator started for a test.
type running struct {
	paths    paths.Paths
	cancel   context.CancelFunc
	done     chan error
	stopOnce sync.Once
}

// testShutdownGrace is the graceful-stop ceiling every test coordinator uses.
//
// Shutdown does not cancel an open stream's context, so any test that stops
// the coordinator while a stream is attached waits this out in full. Short
// here; see defaultShutdownGrace for what production pays and why.
const testShutdownGrace = 500 * time.Millisecond

// start runs a coordinator in this process and waits until it is serving.
func start(t *testing.T, p paths.Paths) *running {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan struct{})
	done := make(chan error, 1)

	go func() {
		done <- Run(ctx, Options{
			Paths:         p,
			Ready:         ready,
			ShutdownGrace: testShutdownGrace,
			API: httpapi.Options{
				StreamHeartbeat: 50 * time.Millisecond,
				StreamPoll:      time.Hour,
			},
		})
	}()

	select {
	case <-ready:
	case err := <-done:
		cancel()
		t.Fatalf("coordinator exited before becoming ready: %v", err)
	case <-time.After(20 * time.Second):
		cancel()
		t.Fatal("coordinator did not become ready")
	}

	r := &running{paths: p, cancel: cancel, done: done}
	t.Cleanup(func() { r.stop(t) })
	return r
}

// stop cancels the coordinator and waits for its shutdown to finish.
//
// It is idempotent because every test registers it as cleanup and some also
// stop explicitly; a second wait on the drained done channel would otherwise
// hang until the timeout and report a shutdown failure that never happened.
func (r *running) stop(t *testing.T) {
	t.Helper()
	r.stopOnce.Do(func() {
		r.cancel()
		select {
		case err := <-r.done:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Errorf("coordinator shutdown: %v", err)
			}
		case <-time.After(20 * time.Second):
			t.Error("coordinator did not shut down")
		}
	})
}

// awaitExit waits for a coordinator that was asked to stop through the API.
func (r *running) awaitExit(t *testing.T) {
	t.Helper()
	r.stopOnce.Do(func() {
		select {
		case err := <-r.done:
			if err != nil {
				t.Errorf("shutdown after an API stop: %v", err)
			}
		case <-time.After(20 * time.Second):
			t.Error("the coordinator did not stop when asked")
		}
		r.cancel()
	})
}

// dial builds an authenticated client for the running coordinator.
func dial(t *testing.T, p paths.Paths) *client.Client {
	t.Helper()
	c, err := client.NewFromPaths(p)
	if err != nil {
		t.Fatal(err)
	}
	if !c.HasToken() {
		t.Fatal("client resolved no owner token")
	}
	return c
}

func TestCoordinatorServesOverItsPrivateSocket(t *testing.T) {
	p := testPaths(t)
	start(t, p)
	c := dial(t, p)
	ctx := context.Background()

	health, err := c.Health(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if health.Status != "ready" {
		t.Fatalf("health = %q, want ready", health.Status)
	}

	version, err := c.Version(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if version.API != "v1" {
		t.Fatalf("api version = %q, want v1", version.API)
	}

	status, err := c.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if status.PID != os.Getpid() {
		t.Fatalf("status pid = %d, want %d", status.PID, os.Getpid())
	}
	if status.SocketPath != p.Socket {
		t.Fatalf("status socket = %q, want %q", status.SocketPath, p.Socket)
	}
}

// TestPrivateStateModes covers the plan's socket and token permission
// requirements: the design fixes both at 0600, and the runtime directory that holds
// the socket at 0700.
func TestPrivateStateModes(t *testing.T) {
	p := testPaths(t)
	start(t, p)

	if err := paths.VerifyPrivateSocket(p.Socket); err != nil {
		t.Errorf("socket: %v", err)
	}
	if err := paths.VerifyPrivateFile(p.Token); err != nil {
		t.Errorf("owner token: %v", err)
	}
	if err := paths.VerifyPrivateFile(p.Lock); err != nil {
		t.Errorf("coordinator lock: %v", err)
	}
	if err := paths.VerifyPrivateFile(p.DB); err != nil {
		t.Errorf("database: %v", err)
	}
	if err := paths.VerifyDir(p.StateDir); err != nil {
		t.Errorf("state directory: %v", err)
	}
	if err := paths.VerifyDir(p.RuntimeDir); err != nil {
		t.Errorf("runtime directory: %v", err)
	}
}

// TestSecondCoordinatorIsRefused is acceptance scenario 27: two coordinators
// racing one state directory yield exactly one owner, and the loser reports
// `coordinator already running` without changing the database or live socket.
func TestSecondCoordinatorIsRefused(t *testing.T) {
	p := testPaths(t)
	start(t, p)

	socketBefore, err := os.Lstat(p.Socket)
	if err != nil {
		t.Fatal(err)
	}
	dbBefore := fileDigest(t, p.DB)

	err = Run(context.Background(), Options{Paths: p})
	if !errors.Is(err, ErrAlreadyRunning) {
		t.Fatalf("second coordinator = %v, want ErrAlreadyRunning", err)
	}
	if !strings.Contains(err.Error(), "coordinator already running") {
		t.Fatalf("error text = %q, want the design's wording", err)
	}

	// The live socket must be the same inode: a loser that unlinked and
	// replaced it would have cut off every connected client.
	socketAfter, err := os.Lstat(p.Socket)
	if err != nil {
		t.Fatalf("the losing start removed the live socket: %v", err)
	}
	if !os.SameFile(socketBefore, socketAfter) {
		t.Fatal("the losing start replaced the live socket")
	}
	if got := fileDigest(t, p.DB); got != dbBefore {
		t.Fatal("the losing start modified the database")
	}

	// The winner is still serving.
	if _, err := dial(t, p).Health(context.Background()); err != nil {
		t.Fatalf("the running coordinator stopped answering: %v", err)
	}
}

// TestConcurrentStartsElectOneOwner is scenario 27's race: many coordinators
// starting at once must produce exactly one lock and socket owner.
func TestConcurrentStartsElectOneOwner(t *testing.T) {
	const racers = 8
	p := testPaths(t)

	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		winners []context.CancelFunc
		losers  int
		others  []error
	)
	ready := make(chan struct{}, racers)

	for range racers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			mine := make(chan struct{})
			go func() { done <- Run(ctx, Options{Paths: p, Ready: mine}) }()

			select {
			case <-mine:
				mu.Lock()
				winners = append(winners, cancel)
				mu.Unlock()
				ready <- struct{}{}
				<-done
			case err := <-done:
				cancel()
				mu.Lock()
				if errors.Is(err, ErrAlreadyRunning) {
					losers++
				} else {
					others = append(others, err)
				}
				mu.Unlock()
			case <-time.After(20 * time.Second):
				cancel()
				mu.Lock()
				others = append(others, errors.New("start neither succeeded nor failed"))
				mu.Unlock()
			}
		}()
	}

	// Let whichever coordinator won finish its work, then release it so the
	// remaining goroutines can unwind.
	<-ready
	mu.Lock()
	for _, cancel := range winners {
		cancel()
	}
	mu.Unlock()
	wg.Wait()

	if len(winners) != 1 {
		t.Fatalf("%d coordinators started, want exactly 1", len(winners))
	}
	if losers != racers-1 {
		t.Fatalf("%d starts reported ErrAlreadyRunning, want %d", losers, racers-1)
	}
	if len(others) > 0 {
		t.Fatalf("unexpected start outcomes: %v", others)
	}
}

// TestStaleSocketIsReclaimed is the crash-restart path: a coordinator that
// died without cleaning up leaves a socket behind, and the next one may remove
// it precisely because it holds the lock the dead process released.
func TestStaleSocketIsReclaimed(t *testing.T) {
	p := testPaths(t)
	first := start(t, p)
	first.stop(t)

	// Simulate a crash rather than the clean stop above: put the socket back
	// with nothing listening on it.
	stale, err := net.Listen("unix", p.Socket)
	if err != nil {
		t.Fatal(err)
	}
	if ul, ok := stale.(*net.UnixListener); ok {
		ul.SetUnlinkOnClose(false)
	}
	stale.Close()
	if _, err := os.Lstat(p.Socket); err != nil {
		t.Fatalf("the stale socket was not left in place: %v", err)
	}

	start(t, p)
	if _, err := dial(t, p).Health(context.Background()); err != nil {
		t.Fatalf("the restarted coordinator is not serving: %v", err)
	}
}

// TestRefusesToReplaceANonSocket keeps stale-socket cleanup from becoming a
// delete-anything primitive. A regular file where the socket belongs means
// something other than a coordinator wrote there, and unlinking it would
// destroy whatever it was.
func TestRefusesToReplaceANonSocket(t *testing.T) {
	p := testPaths(t)
	if err := paths.EnsureDir(p.RuntimeDir); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p.Socket, []byte("not a socket"), 0o600); err != nil {
		t.Fatal(err)
	}

	err := Run(context.Background(), Options{Paths: p})
	if err == nil {
		t.Fatal("a coordinator started over a regular file at the socket path")
	}
	if !errors.Is(err, paths.ErrUnsafePath) {
		t.Fatalf("error = %v, want ErrUnsafePath", err)
	}
	if body, readErr := os.ReadFile(p.Socket); readErr != nil || string(body) != "not a socket" {
		t.Fatal("the refused start destroyed the file at the socket path")
	}
}

// TestRefusesToRemoveALiveSocket covers the contradiction case in
// stale-socket cleanup: the lock says no coordinator is running, but something
// is answering on the socket. Guessing which fact is wrong by unlinking a live
// socket is the guess with the worse failure mode, so the start refuses.
func TestRefusesToRemoveALiveSocket(t *testing.T) {
	p := testPaths(t)
	if err := paths.EnsureDir(p.RuntimeDir); err != nil {
		t.Fatal(err)
	}
	impostor, err := net.Listen("unix", p.Socket)
	if err != nil {
		t.Fatal(err)
	}
	defer impostor.Close()
	go func() {
		for {
			conn, err := impostor.Accept()
			if err != nil {
				return
			}
			conn.Close()
		}
	}()

	// Run in a goroutine: a coordinator that wrongly claimed the socket would
	// go on serving, and this must report that rather than hang.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Run(ctx, Options{Paths: p}) }()

	select {
	case err := <-done:
		if !errors.Is(err, ErrAlreadyRunning) {
			t.Fatalf("start over a live socket = %v, want ErrAlreadyRunning", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("a coordinator started over a live socket instead of refusing")
	}
	if _, err := os.Lstat(p.Socket); err != nil {
		t.Fatalf("the refused start removed the live socket: %v", err)
	}
}

// TestSocketIsRemovedOnCleanShutdown keeps the next start from having to
// reason about a socket this one could have cleaned up itself.
func TestSocketIsRemovedOnCleanShutdown(t *testing.T) {
	p := testPaths(t)
	r := start(t, p)
	r.stop(t)

	if _, err := os.Lstat(p.Socket); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("socket after clean shutdown: %v, want it removed", err)
	}
}

// TestRestartPreservesTheDatabase is the exit gate's last line and
// acceptance scenario 6's storage half.
func TestRestartPreservesTheDatabase(t *testing.T) {
	p := testPaths(t)
	first := start(t, p)

	c := dial(t, p)
	created, _, err := c.CreateChannel(context.Background(),
		httpapi.CreateChannelBody{Name: "project-a", Root: t.TempDir()}, "create-1")
	if err != nil {
		t.Fatal(err)
	}
	first.stop(t)

	digestAfterStop := fileDigest(t, p.DB)

	start(t, p)
	after := dial(t, p)
	channels, err := after.ListChannels(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(channels) != 1 || channels[0].ID != created.ID {
		t.Fatalf("channels after restart = %+v, want the one created before it", channels)
	}
	if got := fileDigest(t, p.DB); got != digestAfterStop {
		t.Fatal("restarting the coordinator rewrote the database")
	}
}

// TestGracefulStopThroughTheAPI covers `veil daemon stop`: the response is
// delivered, then the coordinator shuts down and releases its socket.
func TestGracefulStopThroughTheAPI(t *testing.T) {
	p := testPaths(t)
	r := start(t, p)

	out, err := dial(t, p).Stop(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !out.Stopping {
		t.Fatal("stop did not acknowledge")
	}

	r.awaitExit(t)

	if _, err := os.Lstat(p.Socket); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("socket after an API stop: %v, want it removed", err)
	}
}

// TestTokenRotationPreservesQueuedWork is acceptance scenario 28's
// in-flight-work clause: rotating the owner token must not disturb work the
// coordinator has already committed to.
func TestTokenRotationPreservesQueuedWork(t *testing.T) {
	p := testPaths(t)
	start(t, p)
	c := dial(t, p)
	ctx := context.Background()

	ch, _, err := c.CreateChannel(ctx, httpapi.CreateChannelBody{Name: "project-a", Root: t.TempDir()}, "create-1")
	if err != nil {
		t.Fatal(err)
	}
	// A queued job needs a binding and a resolved mention, neither of which
	// has a daemon-layer endpoint, so it is created through the store the way the domain layer and the scheduler
	// will create it.
	jobsBefore := seedQueuedJob(t, p, ch.ID)

	rotation, err := c.RotateToken(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if rotation.Generation != 2 {
		t.Fatalf("generation = %d, want 2", rotation.Generation)
	}

	// The old client's token is now invalid; a fresh one reads the new file.
	if _, err := c.Status(ctx); err == nil {
		t.Fatal("the pre-rotation client still authenticates")
	}
	after := dial(t, p)
	jobs, err := after.ListJobs(ctx, ch.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != len(jobsBefore) {
		t.Fatalf("%d jobs after rotation, want %d", len(jobs), len(jobsBefore))
	}
	for i, j := range jobs {
		if j.ID != jobsBefore[i].ID.String() || j.State != string(jobsBefore[i].State) {
			t.Fatalf("job %d changed across rotation: %+v", i, j)
		}
	}
}

// TestRotatedTokenClosesOldStreamsOverTheSocket exercises an earlier review through the
// real client and the real socket rather than through an in-process handler.
func TestRotatedTokenClosesOldStreamsOverTheSocket(t *testing.T) {
	p := testPaths(t)
	start(t, p)
	c := dial(t, p)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	ch, _, err := c.CreateChannel(ctx, httpapi.CreateChannelBody{Name: "project-a", Root: t.TempDir()}, "create-1")
	if err != nil {
		t.Fatal(err)
	}

	streamErr := make(chan error, 1)
	go func() {
		streamErr <- c.StreamChannelEvents(ctx, ch.ID, "", func(httpapi.MessageView) error { return nil })
	}()

	// Rotating through a second client leaves the streaming client on the old
	// generation, which is the case under test.
	rotator := dial(t, p)
	waitFor(t, "the stream to be established", func() bool {
		st, err := rotator.Status(ctx)
		return err == nil && st.OpenStreams == 1
	})
	if _, err := rotator.RotateToken(ctx); err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-streamErr:
		var apiErr *client.Error
		if !errors.As(err, &apiErr) || apiErr.Code() != "token_rotated" {
			t.Fatalf("stream ended with %v, want a token_rotated notice", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the stream authenticated with the superseded token stayed open")
	}
}

// TestClientStreamsEventsOverTheSocket is the client's own round trip: replay,
// then follow, over the real transport.
func TestClientStreamsEventsOverTheSocket(t *testing.T) {
	p := testPaths(t)
	start(t, p)
	c := dial(t, p)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	ch, _, err := c.CreateChannel(ctx, httpapi.CreateChannelBody{Name: "project-a", Root: t.TempDir()}, "create-1")
	if err != nil {
		t.Fatal(err)
	}
	seedMessages(t, p, ch.ID, "one", "two")

	received := make(chan httpapi.MessageView, 4)
	go func() {
		_ = c.StreamChannelEvents(ctx, ch.ID, "", func(m httpapi.MessageView) error {
			received <- m
			return nil
		})
	}()

	for _, want := range []string{"one", "two"} {
		select {
		case got := <-received:
			if got.Body != want {
				t.Fatalf("streamed body = %q, want %q", got.Body, want)
			}
		case <-time.After(20 * time.Second):
			t.Fatalf("no streamed event for %q", want)
		}
	}
}

// TestClientReportsNoCoordinator distinguishes "nothing is running" from a
// failure the coordinator returned, which is the difference between `daemon
// start` and a bug report.
func TestClientReportsNoCoordinator(t *testing.T) {
	p := testPaths(t)
	if err := paths.EnsureDir(p.StateDir); err != nil {
		t.Fatal(err)
	}
	if _, err := auth.Create(p.Token); err != nil {
		t.Fatal(err)
	}
	c := dial(t, p)

	if _, err := c.Health(context.Background()); !errors.Is(err, client.ErrNotRunning) {
		t.Fatalf("health with no coordinator = %v, want ErrNotRunning", err)
	}
}

func TestProbeReportsWhetherACoordinatorAnswers(t *testing.T) {
	p := testPaths(t)
	if Probe(p.Socket) {
		t.Fatal("Probe found a coordinator before one started")
	}
	start(t, p)
	if !Probe(p.Socket) {
		t.Fatal("Probe missed a running coordinator")
	}
}

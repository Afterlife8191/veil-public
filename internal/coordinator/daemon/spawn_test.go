package daemon

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Afterlife8191/veil-public/internal/coordinator/paths"
)

// childEnv makes this test binary act as the spawned coordinator instead of
// running tests.
//
// Start execs `<binary> daemon serve`, so covering the detached start needs a
// real second process. Re-execing the test binary is what makes that possible
// without teaching the test suite to compile cmd/veil: the child below runs the
// same daemon.Run with the same readiness pipe that cmdDaemonServe does, which
// is the code under test. What it does not cover is cmd/veil's own argument
// parsing, which holds no startup logic.
const childEnv = "VEIL_DAEMON_TEST_CHILD"

func TestMain(m *testing.M) {
	if os.Getenv(childEnv) != "" {
		os.Exit(runTestChild())
	}
	os.Exit(m.Run())
}

// runTestChild is cmdDaemonServe's body: resolve paths from the environment,
// run, and let the failure reporting inside Run do the talking.
func runTestChild() int {
	p, err := paths.Resolve()
	if err != nil {
		return 1
	}
	if err := daemonRun(p); err != nil {
		return 1
	}
	return 0
}

func daemonRun(p paths.Paths) error {
	return Run(context.Background(), Options{Paths: p, ReadyFile: ReadyFileFromEnv()})
}

// spawnEnv points this process's XDG variables at private directories and
// returns the paths a child will resolve from them.
//
// The child inherits this environment, so setting it here is what gives parent
// and child the same view of where the state lives.
func spawnEnv(t *testing.T) paths.Paths {
	t.Helper()

	// The runtime directory is kept short and outside t.TempDir(): a Unix
	// socket path is capped near 104 bytes, and a test temp path plus /veil
	// /veil.sock can exceed it.
	runtime, err := os.MkdirTemp("", "veilrt")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(runtime) })

	root := t.TempDir()
	t.Setenv(childEnv, "1")
	t.Setenv("XDG_STATE_HOME", filepath.Join(root, "state"))
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(root, "config"))
	t.Setenv("XDG_RUNTIME_DIR", runtime)

	p, err := paths.Resolve()
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// TestDetachedStartReportsWhySetupFailed is the an earlier review.
//
// `daemon start` detaches the child's standard streams, so an error returned
// from setup used to reach nobody: the parent read EOF on the readiness pipe,
// reported "coordinator exited before becoming ready", and pointed at a log the
// error had never been written to. Socket, token, and migration failures are
// all the acceptance cases, and all of them looked identical and undiagnosable.
//
// The injected failure is a regular file where the socket belongs, which fails
// in listen — late enough that the log is already open, so both destinations
// can be asserted.
func TestDetachedStartReportsWhySetupFailed(t *testing.T) {
	p := spawnEnv(t)
	if err := p.EnsureRuntimeDir(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p.Socket, []byte("not a socket"), paths.FileMode); err != nil {
		t.Fatal(err)
	}

	err := Start(exeForChild(t), p)
	if err == nil {
		t.Fatal("Start succeeded against a socket path holding a regular file")
	}

	// The operator must learn the cause from the command they ran.
	if !strings.Contains(err.Error(), "coordinator failed to start") {
		t.Errorf("error does not report a startup failure: %v", err)
	}
	if !strings.Contains(err.Error(), "socket") {
		t.Errorf("error does not name the failing resource: %v", err)
	}
	if strings.Contains(err.Error(), "exited before becoming ready") {
		t.Errorf("a reported failure was still described as an unexplained exit: %v", err)
	}

	// And the log the message points at must actually hold it.
	logged, readErr := os.ReadFile(p.LogFile())
	if readErr != nil {
		t.Fatalf("read coordinator log: %v", readErr)
	}
	if !strings.Contains(string(logged), "coordinator failed to start") {
		t.Errorf("the coordinator log does not record the startup failure: %s", logged)
	}
}

// TestDetachedStartSucceeds covers the same spawn path when nothing is wrong,
// so the failure test above cannot pass by breaking startup outright.
func TestDetachedStartSucceeds(t *testing.T) {
	p := spawnEnv(t)

	if err := Start(exeForChild(t), p); err != nil {
		t.Fatalf("Start: %v", err)
	}
	// The child is detached and would outlive the test run otherwise.
	t.Cleanup(func() {
		_, _ = dial(t, p).Stop(context.Background())
	})

	if !Probe(p.Socket) {
		t.Fatal("no coordinator answered on the socket after a successful start")
	}
	if err := Start(exeForChild(t), p); err == nil {
		t.Fatal("a second start against a live coordinator succeeded")
	}
}

// exeForChild returns this test binary, which TestMain turns into a
// coordinator when childEnv is set.
func exeForChild(t *testing.T) string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	return exe
}

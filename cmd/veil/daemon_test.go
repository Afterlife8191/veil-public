package main

import (
	"bytes"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Afterlife8191/veil-public/internal/coordinator/paths"
)

// sandboxXDG points state, config, and runtime at empty private directories,
// so a daemon command resolves paths where no coordinator has ever run.
func sandboxXDG(t *testing.T) {
	t.Helper()
	root := t.TempDir()
	// A Unix socket path is capped near 104 bytes, so the runtime directory
	// stays short rather than nesting under the test's temp path.
	runtime, err := os.MkdirTemp("", "veilrt")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(runtime) })

	t.Setenv("XDG_STATE_HOME", filepath.Join(root, "state"))
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(root, "config"))
	t.Setenv("XDG_RUNTIME_DIR", runtime)
}

// captureStdout runs fn with os.Stdout redirected and returns what it printed.
func captureStdout(t *testing.T, fn func() error) (string, error) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	saved := os.Stdout
	os.Stdout = w

	done := make(chan string, 1)
	go func() {
		var buf bytes.Buffer
		_, _ = io.Copy(&buf, r)
		done <- buf.String()
	}()

	runErr := fn()
	os.Stdout = saved
	w.Close()
	out := <-done
	r.Close()
	return out, runErr
}

// TestDaemonStopSucceedsWhenNothingIsRunning pins the control-plane exit code
// and wording the design defines for `stop`.
//
// `stop` is repeat-safe, and the later half of a retried stop finds no
// listener — Shutdown closes it before draining. The operator asked for a
// coordinator that is not running, and the failed dial is the evidence there
// is not one, so that is success. Reporting failure would make a completed
// shutdown look like a broken one.
//
// The wording is asserted, not just the exit code: the design gives the two outcomes
// different words on purpose, because both exit 0 and a script's log is often
// the only place the difference is visible.
func TestDaemonStopSucceedsWhenNothingIsRunning(t *testing.T) {
	sandboxXDG(t)

	out, err := captureStdout(t, func() error { return cmdDaemonStop(nil) })
	if err != nil {
		t.Fatalf("daemon stop with no coordinator = %v, want success", err)
	}
	if got := strings.TrimSpace(out); got != "no coordinator was running" {
		t.Errorf("output = %q, want the not-running wording", got)
	}
	// The acknowledgement wording must be a different sentence, or the two
	// outcomes are indistinguishable in exactly the log where it matters.
	if strings.Contains(out, "coordinator stopping") {
		t.Error("the not-running case printed the acknowledgement wording")
	}
}

// TestDaemonStopReportsAnUnreachableCoordinator is the boundary on the success
// above, and an earlier review finding.
//
// `stop` treats a *failed dial* as evidence of absence, which is only true for
// the two causes that prove it. A socket this process may not open proves the
// opposite of absence: something is there. Exiting 0 with the not-running
// wording would tell an operator — or a script reading nothing but the log —
// that a coordinator which is still alive had stopped.
func TestDaemonStopReportsAnUnreachableCoordinator(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root is not stopped by the socket mode this test relies on")
	}
	sandboxXDG(t)

	p, err := paths.Resolve()
	if err != nil {
		t.Fatal(err)
	}
	if err := p.EnsureRuntimeDir(); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("unix", p.Socket)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	if err := os.Chmod(p.Socket, 0o000); err != nil {
		t.Fatal(err)
	}

	out, err := captureStdout(t, func() error { return cmdDaemonStop(nil) })
	if err == nil {
		t.Fatal("daemon stop against an unreachable socket reported success")
	}
	if strings.Contains(out, "no coordinator was running") {
		t.Errorf("output = %q: a socket that could not be opened was reported as absence", out)
	}
}

// TestOtherDaemonCommandsStillFailWhenNothingIsRunning is the boundary on the
// exemption above: only `stop` treats a missing coordinator as success, because
// only `stop` is asking for a state that absence already satisfies.
func TestOtherDaemonCommandsStillFailWhenNothingIsRunning(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func([]string) error
	}{
		{"status", cmdDaemonStatus},
		{"logs", cmdDaemonLogs},
		{"rotate-token", cmdDaemonRotateToken},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sandboxXDG(t)
			if err := tc.run(nil); err == nil {
				t.Fatalf("daemon %s with no coordinator succeeded", tc.name)
			}
		})
	}
}

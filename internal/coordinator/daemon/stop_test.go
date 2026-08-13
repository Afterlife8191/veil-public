package daemon

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"testing"
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/client"
	"github.com/Afterlife8191/veil-public/internal/coordinator/httpapi"
)

// TestRepeatedStopAgainstTheRealDaemon is an earlier review's evidence.
//
// The conformance walk in package httpapi proves the transport contract, but
// its stop hook is a fixture closure that never shuts a server down — so it
// could not see what the production lifecycle does, and the reviewer was right
// that it is not sufficient evidence on its own. This drives the real thing:
// a coordinator process, its listener, and http.Server.Shutdown.
//
// It asserts the contract the design narrowed to on 2026-08-02: only *concurrent*
// repeats share the acknowledgement, and once shutdown begins the listener
// closes, so a later repeat finds no listener rather than a response. The
// earlier wording promised an acknowledgement during the drain, which the
// daemon cannot send — that is an earlier review, and this is the resolved form.
func TestRepeatedStopAgainstTheRealDaemon(t *testing.T) {
	p := testPaths(t)
	r := start(t, p)
	c := dial(t, p)
	ctx := context.Background()

	first, err := c.Stop(ctx)
	if err != nil {
		t.Fatalf("first stop: %v", err)
	}
	if !first.Stopping {
		t.Fatal("the first stop did not acknowledge")
	}

	// The narrowed contract: a repeat that is no longer concurrent finds no
	// listener. It is polled rather than asserted on the first try because the
	// boundary is a real race — the response can reach this client before the
	// serve goroutine has closed the listener, and a repeat inside that window
	// is the concurrent case, which legitimately gets the acknowledgement
	// again. What must be true is that the window closes and stays closed.
	//
	// Every repeat is checked on the way, not only the value the poll converges
	// to. Checking only the last one is what let an earlier review through: a repeat
	// that reused the acknowledged connection as Shutdown closed it reported a
	// bare EOF, and the poll simply tried again.
	//
	// The oracle is the contract with nothing forgiven — two outcomes, and a raw
	// transport error is neither. An earlier version of this test tolerated one
	// dropped connection for a race the client did not cause; an earlier review was
	// right that recording the defect in the test is not satisfying the
	// contract, and Client.Stop now retries an unanswered round trip instead.
	waitFor(t, "the listener to close after shutdown begins", func() bool {
		view, err := c.Stop(ctx)
		switch {
		case err == nil && !view.Stopping:
			t.Fatal("a concurrent repeat answered without acknowledging")
		case err == nil:
			return false
		case errors.Is(err, client.ErrNotRunning):
			return true
		default:
			t.Fatalf("repeat during shutdown = %v; the design defines two outcomes — the "+
				"concurrent acknowledgement or ErrNotRunning — and a raw transport "+
				"error is neither", err)
			return true
		}
		return false
	})

	r.awaitExit(t)

	// Shutdown happened once and completed: the socket is gone, so a later
	// caller gets the unambiguous "nothing is running" rather than a socket
	// that answers nothing.
	if _, err := os.Lstat(p.Socket); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("socket after a repeated stop: %v, want it removed", err)
	}
	if _, err := c.Stop(ctx); !errors.Is(err, client.ErrNotRunning) {
		t.Fatalf("stop after exit = %v, want ErrNotRunning", err)
	}
}

// TestStopWhileAStreamIsOpen is the case an earlier review was found with.
//
// A live event stream holds the graceful shutdown open, which is the only
// situation where the coordinator is meaningfully "still shutting down" for
// long enough for a repeat to arrive.
//
// It waits out the whole grace period, and that is the point rather than an
// accident: Shutdown does not cancel an active request's context, so the
// stream never goes idle and only the deadline ends it. An earlier version of
// this comment claimed the opposite — that the process exits rather than
// waiting — which review round 4 caught. The test is fast only because `start`
// configures a 500ms grace; production pays the full ten seconds, which is
// what the design L9 records.
func TestStopWhileAStreamIsOpen(t *testing.T) {
	p := testPaths(t)
	r := start(t, p)
	c := dial(t, p)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch, _, err := c.CreateChannel(ctx, httpapi.CreateChannelBody{Name: "drain", Root: t.TempDir()}, "drain-1")
	if err != nil {
		t.Fatal(err)
	}

	streamErr := make(chan error, 1)
	go func() {
		streamErr <- c.StreamChannelEvents(ctx, ch.ID, "", func(httpapi.MessageView) error { return nil })
	}()
	waitFor(t, "the stream to be established", func() bool {
		st, err := c.Status(ctx)
		return err == nil && st.OpenStreams == 1
	})

	started := time.Now()
	if _, err := c.Stop(ctx); err != nil {
		t.Fatalf("stop with a stream open: %v", err)
	}

	select {
	case <-streamErr:
	case <-time.After(20 * time.Second):
		t.Fatal("the event stream outlived the shutdown it was holding open")
	}
	r.awaitExit(t)

	// L9, asserted rather than described. The stream is what holds shutdown
	// open, and nothing cancels it, so the deadline is the only thing that ends
	// it: the stop cannot complete faster than the grace period. If this ever
	// fails low, something has started cancelling stream contexts at shutdown —
	// which is the fix L9 asks for, and this assertion is then the thing to
	// delete, deliberately.
	if elapsed := time.Since(started); elapsed < testShutdownGrace {
		t.Fatalf("shutdown with an open stream took %s, less than the %s grace; "+
			"L9 says the grace is what ends the stream", elapsed, testShutdownGrace)
	}
}

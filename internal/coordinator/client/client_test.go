package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/httpapi"
)

// testToken is a syntactically valid owner token. The tests here never check
// authentication; they need one only so the client sets the header.
const testToken = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY"

// serve puts h behind a Unix socket and returns a client pointed at it.
//
// The socket is real rather than an httptest.Server over TCP, because the dial
// path — including its "nothing is listening" detection — is part of what this
// package is for.
func serve(t *testing.T, h http.Handler) *Client {
	t.Helper()

	socket := listenOn(t, &http.Server{Handler: h})
	c, err := New(Options{Socket: socket, Token: testToken})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// listenOn binds srv to a fresh Unix socket and returns its path. It takes a
// built server rather than a handler so a test can install hooks — ConnState,
// in particular — before anything is served.
func listenOn(t *testing.T, srv *http.Server) string {
	t.Helper()

	socket := filepath.Join(socketDir(t), "veil.sock")
	ln, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	return socket
}

// socketDir returns a private directory short enough to hold a socket path: a
// Unix socket path is capped near 104 bytes, which t.TempDir() can exceed.
func socketDir(t *testing.T) string {
	t.Helper()

	dir, err := os.MkdirTemp("", "veilclt")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func handler(fn http.HandlerFunc) http.Handler { return fn }

// TestOversizedResponseIsRefused pins the read cap. A coordinator that has
// gone wrong must not be able to grow this process without bound, and the
// client must fail rather than hand a truncated body to a caller as success.
func TestOversizedResponseIsRefused(t *testing.T) {
	c := serve(t, handler(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":{"status":"`))
		// Comfortably past the 8 MiB cap, written in chunks so the test does
		// not hold the whole body in memory either.
		chunk := strings.Repeat("a", 1<<20)
		for range 9 {
			if _, err := w.Write([]byte(chunk)); err != nil {
				return
			}
		}
		_, _ = w.Write([]byte(`"}}`))
	}))

	if _, err := c.Health(context.Background()); err == nil {
		t.Fatal("a response past the read cap was accepted")
	}
}

func TestMalformedEnvelopesAreReportedNotPanicked(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   func(t *testing.T, err error)
	}{
		{
			name: "success body is not JSON", status: http.StatusOK, body: "this is not json",
			want: func(t *testing.T, err error) {
				if err == nil || !strings.Contains(err.Error(), "decode response") {
					t.Fatalf("err = %v, want a decode failure", err)
				}
			},
		},
		{
			name: "success envelope has the wrong data shape", status: http.StatusOK,
			body: `{"data":["not","a","health","view"]}`,
			want: func(t *testing.T, err error) {
				if err == nil || !strings.Contains(err.Error(), "decode response data") {
					t.Fatalf("err = %v, want a data decode failure", err)
				}
			},
		},
		{
			name: "error status carries no envelope", status: http.StatusBadGateway, body: "upstream broke",
			want: func(t *testing.T, err error) {
				var apiErr *Error
				if !errors.As(err, &apiErr) {
					t.Fatalf("err = %v, want *client.Error", err)
				}
				if apiErr.Status != http.StatusBadGateway {
					t.Errorf("status = %d, want 502", apiErr.Status)
				}
				// With no code to report, the raw body is the only diagnostic
				// there is; losing it would leave the caller with nothing.
				if apiErr.Code() != "unknown" || !strings.Contains(apiErr.API.Message, "upstream broke") {
					t.Errorf("error = %+v, want the body preserved under code unknown", apiErr.API)
				}
			},
		},
		{
			name: "error status carries a proper envelope", status: http.StatusNotFound,
			body: `{"error":{"code":"not_found","message":"no such channel"}}`,
			want: func(t *testing.T, err error) {
				var apiErr *Error
				if !errors.As(err, &apiErr) {
					t.Fatalf("err = %v, want *client.Error", err)
				}
				if apiErr.Code() != "not_found" {
					t.Errorf("code = %q, want not_found", apiErr.Code())
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := serve(t, handler(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			_, err := c.Health(context.Background())
			tc.want(t, err)
		})
	}
}

// TestReadEventsParsesTheFraming exercises the SSE reader directly, which is
// the only way to fix awkward framing — multi-line data, comments, and an
// unknown event type — without a coordinator willing to emit it.
func TestReadEventsParsesTheFraming(t *testing.T) {
	stream := strings.Join([]string{
		": heartbeat",
		"",
		"retry: 3000",
		"",
		"id: cursor-one",
		"event: message",
		`data: {"seq":1,"body":"first"}`,
		"",
		"event: nudge", // a coordinator newer than this client
		`data: {"seq":99}`,
		"",
		"event: message",
		`data: {"seq":2,`,
		`data: "body":"second"}`,
		"",
	}, "\n") + "\n"

	var got []httpapi.MessageView
	err := readEvents(strings.NewReader(stream), func(m httpapi.MessageView) error {
		got = append(got, m)
		return nil
	})
	if err != nil {
		t.Fatalf("readEvents: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("delivered %d events, want 2 (an unknown type must be ignored, not delivered)", len(got))
	}
	if got[0].Seq != 1 || got[0].Body != "first" {
		t.Errorf("first event = %+v", got[0])
	}
	// Two data lines are one payload joined by a newline; parsing them
	// separately would fail to decode rather than silently drop a field.
	if got[1].Seq != 2 || got[1].Body != "second" {
		t.Errorf("multi-line event = %+v", got[1])
	}
}

// TestReadEventsSurfacesAnInStreamError covers the rotation notice: the server
// ending a stream deliberately must be distinguishable from a dropped
// connection, or a client cannot know to re-read its token.
func TestReadEventsSurfacesAnInStreamError(t *testing.T) {
	stream := "event: error\n" +
		`data: {"code":"token_rotated","message":"the owner token was rotated"}` + "\n\n"

	err := readEvents(strings.NewReader(stream), func(httpapi.MessageView) error {
		t.Error("an error event was delivered as a message")
		return nil
	})
	var apiErr *Error
	if !errors.As(err, &apiErr) {
		t.Fatalf("err = %v, want *client.Error", err)
	}
	if apiErr.Code() != "token_rotated" {
		t.Errorf("code = %q, want token_rotated", apiErr.Code())
	}
}

// TestReadEventsRefusesAnUnboundedLine is the framing half of the read cap: a
// data line that never ends must stop the stream rather than grow the buffer.
func TestReadEventsRefusesAnUnboundedLine(t *testing.T) {
	huge := "event: message\ndata: " + strings.Repeat("x", maxEventBytes+1)
	err := readEvents(strings.NewReader(huge), func(httpapi.MessageView) error {
		t.Error("an oversized event was delivered")
		return nil
	})
	if err == nil {
		t.Fatal("an event past the size cap was accepted")
	}
}

// TestStreamStopsWhenTheContextIsCancelled proves the caller's context is the
// only bound on a stream. The client sets no request timeout precisely so that
// a healthy stream can last, which makes cancellation the sole way out.
func TestStreamStopsWhenTheContextIsCancelled(t *testing.T) {
	served := make(chan struct{})
	c := serve(t, handler(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		http.NewResponseController(w).Flush()
		close(served)
		<-r.Context().Done() // hold the stream open until the client leaves
	}))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- c.StreamChannelEvents(ctx, "chan", "", func(httpapi.MessageView) error { return nil })
	}()

	select {
	case <-served:
	case <-time.After(5 * time.Second):
		t.Fatal("the server never saw the stream request")
	}
	cancel()

	select {
	case err := <-done:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("stream ended with %v, want nil or context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the stream did not end when its context was cancelled")
	}
}

// TestStreamRequestFailureIsAnAPIError covers the pre-stream failure path: the
// request is refused before the response becomes a stream, so it answers with
// the ordinary JSON envelope and must be decoded as one.
func TestStreamRequestFailureIsAnAPIError(t *testing.T) {
	c := serve(t, handler(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":{"code":"unauthorized","message":"owner token required"}}`))
	}))

	err := c.StreamChannelEvents(context.Background(), "chan", "", func(httpapi.MessageView) error { return nil })
	var apiErr *Error
	if !errors.As(err, &apiErr) {
		t.Fatalf("err = %v, want *client.Error", err)
	}
	if apiErr.Status != http.StatusUnauthorized || apiErr.Code() != "unauthorized" {
		t.Errorf("error = %d/%s, want 401/unauthorized", apiErr.Status, apiErr.Code())
	}
}

// TestNoCoordinatorIsDistinguishedFromAFailedCall keeps the "is it running"
// answer separate from "it answered and refused", which `daemon status`
// branches on.
func TestNoCoordinatorIsDistinguishedFromAFailedCall(t *testing.T) {
	c, err := New(Options{Socket: filepath.Join(socketDir(t), "veil.sock"), Token: testToken})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Health(context.Background()); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("err = %v, want ErrNotRunning", err)
	}
}

// TestAStaleSocketIsStillAbsence pins the other half of that answer: a socket
// file left behind by a coordinator that died is not a coordinator. This is the
// case the an earlier review narrowing must not break — `daemon start` reclaims a stale
// socket, and `stop` reports nothing was running rather than an error.
func TestAStaleSocketIsStillAbsence(t *testing.T) {
	socket := filepath.Join(socketDir(t), "veil.sock")
	ln, err := net.Listen("unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	// Keep the file after closing the listener, which is what a killed
	// coordinator leaves behind.
	ln.(*net.UnixListener).SetUnlinkOnClose(false)
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}

	c, err := New(Options{Socket: socket, Token: testToken})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Stop(context.Background()); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("stop against a stale socket = %v, want ErrNotRunning", err)
	}
}

// TestAnUnreachableSocketIsNotAbsence is an earlier review finding.
//
// A dial that fails because this process may not open the socket says nothing
// about whether a coordinator is behind it. Reporting absence there is what let
// `veil daemon stop` exit 0 — printing "no coordinator was running" — against a
// daemon that stayed alive. The client must surface the permission failure so
// the CLI reports it.
func TestAnUnreachableSocketIsNotAbsence(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root is not stopped by the socket mode this test relies on")
	}

	socket := listenOn(t, &http.Server{Handler: handler(func(w http.ResponseWriter, _ *http.Request) {
		writeData(w, `{"stopping":true}`)
	})})
	if err := os.Chmod(socket, 0o000); err != nil {
		t.Fatal(err)
	}

	c, err := New(Options{Socket: socket, Token: testToken})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Stop(context.Background())
	if err == nil {
		t.Fatal("stop against an unreachable socket succeeded")
	}
	if errors.Is(err, ErrNotRunning) {
		t.Fatalf("stop against an unreachable socket = %v, reported as absence; "+
			"a live coordinator this process cannot reach is not a stopped one", err)
	}
	if !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("err = %v, want the permission failure preserved", err)
	}
}

// TestStopDoesNotLeaveItsConnectionPooled is an earlier review finding.
//
// The narrowed the design contract says a later repeat finds no listener. That only
// holds if the repeat dials: a repeat that reuses the acknowledged connection
// meets it as the server closes it and gets a bare EOF instead, which is what
// made the real-daemon test flaky under -count. The property is asserted where
// it lives — one connection per stop — because against a real daemon it is a
// race, and a race cannot be pinned by repetition alone.
func TestStopDoesNotLeaveItsConnectionPooled(t *testing.T) {
	var conns atomic.Int64
	srv := &http.Server{
		Handler: handler(func(w http.ResponseWriter, _ *http.Request) {
			writeData(w, `{"stopping":true}`)
		}),
		ConnState: func(_ net.Conn, state http.ConnState) {
			if state == http.StateNew {
				conns.Add(1)
			}
		},
	}
	socket := listenOn(t, srv)

	c, err := New(Options{Socket: socket, Token: testToken})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for i := range 2 {
		if _, err := c.Stop(ctx); err != nil {
			t.Fatalf("stop %d: %v", i+1, err)
		}
	}
	if got := conns.Load(); got != 2 {
		t.Fatalf("stop opened %d connections for 2 calls; an acknowledged stop must not "+
			"leave its connection pooled for the repeat to reuse", got)
	}

	// The discard is scoped to stop. An ordinary call still keeps its
	// connection, or every command would pay a fresh dial.
	before := conns.Load()
	for range 2 {
		if _, err := c.Health(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if got := conns.Load() - before; got != 1 {
		t.Errorf("two health calls opened %d connections, want 1", got)
	}
}

// TestStopRetriesAnUnansweredRequest is an earlier review finding.
//
// A stop can lose its connection without ever getting an answer: a dial
// accepted an instant before the listener closes, or a pooled connection the
// server closes as the request goes out. the design defines two outcomes and a raw
// EOF is neither, so the client asks again on a fresh connection rather than
// handing the caller a transport error — or, worse, guessing what the answer
// would have been.
func TestStopRetriesAnUnansweredRequest(t *testing.T) {
	var attempts atomic.Int64
	socket := listenOn(t, &http.Server{Handler: handler(func(w http.ResponseWriter, _ *http.Request) {
		if attempts.Add(1) == 1 {
			dropConnection(t, w)
			return
		}
		writeData(w, `{"stopping":true}`)
	})})

	c, err := New(Options{Socket: socket, Token: testToken})
	if err != nil {
		t.Fatal(err)
	}
	out, err := c.Stop(context.Background())
	if err != nil {
		t.Fatalf("stop = %v, want the retry to reach the coordinator", err)
	}
	if !out.Stopping {
		t.Error("the retried stop did not acknowledge")
	}
	if got := attempts.Load(); got != 2 {
		t.Errorf("coordinator saw %d requests, want 2", got)
	}
}

// TestStopReportsARequestItCouldNeverGetAnsweredIsTheBoundaryOnTheRetry.
//
// The retry is bounded, and what it must never do is decide for itself. A
// coordinator that drops every connection is a fault to report: the caller
// gets the error, not a fabricated acknowledgement and not ErrNotRunning,
// which would be the an earlier review defect wearing the retry as a costume.
func TestStopReportsARequestItCouldNeverGetAnsweredIsTheBoundaryOnTheRetry(t *testing.T) {
	var attempts atomic.Int64
	socket := listenOn(t, &http.Server{Handler: handler(func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		dropConnection(t, w)
	})})

	c, err := New(Options{Socket: socket, Token: testToken})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Stop(context.Background())
	if err == nil {
		t.Fatal("a stop that was never answered reported success")
	}
	if errors.Is(err, ErrNotRunning) {
		t.Errorf("err = %v: a coordinator that answers nothing is not an absent one", err)
	}
	if got := attempts.Load(); got != stopAttempts {
		t.Errorf("coordinator saw %d requests, want the bound of %d", got, stopAttempts)
	}
}

// TestStopDoesNotRetryAnAnsweredRefusal keeps the retry to the case that has no
// answer. A refusal *is* an answer, and repeating it would turn one rejected
// request into three.
func TestStopDoesNotRetryAnAnsweredRefusal(t *testing.T) {
	var attempts atomic.Int64
	socket := listenOn(t, &http.Server{Handler: handler(func(w http.ResponseWriter, _ *http.Request) {
		attempts.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = io.WriteString(w, `{"error":{"code":"unauthorized","message":"no"}}`)
	})})

	c, err := New(Options{Socket: socket, Token: testToken})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Stop(context.Background())
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.Code() != "unauthorized" {
		t.Fatalf("err = %v, want the coordinator's refusal", err)
	}
	if got := attempts.Load(); got != 1 {
		t.Errorf("coordinator saw %d requests, want 1", got)
	}
}

// TestOnlyAnUnansweredRoundTripIsRetryable pins the exclusion table Stop's
// retry is decided by, one case per reason.
//
// The dial row is the load-bearing one and is why this test exists: a dial that
// failed never sent the request, so retrying it would repeat an identical
// failure — and, for the permission case D20 exists for, would turn one honest
// `EACCES` into three before reporting it. The permission tests above prove the
// error that comes out, not how many attempts produced it.
func TestOnlyAnUnansweredRoundTripIsRetryable(t *testing.T) {
	post := func(err error) error { return &url.Error{Op: "Post", URL: "http://veil/v1/daemon/stop", Err: err} }

	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"a connection that died before answering", post(io.EOF), true},
		{"a connection reset mid-request", post(&net.OpError{Op: "read", Err: syscall.ECONNRESET}), true},
		{"a dial refused by permissions", post(&net.OpError{Op: "dial", Err: syscall.EACCES}), false},
		{"a dial that found nothing", fmt.Errorf("%w at /x/veil.sock", ErrNotRunning), false},
		{"the coordinator's refusal", &Error{Status: 401, API: httpapi.APIError{Code: "unauthorized"}}, false},
		{"the caller's deadline", post(context.DeadlineExceeded), false},
		{"the caller's cancellation", post(context.Canceled), false},
		{"a response we could not decode", errors.New("decode response data: unexpected end of JSON input"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := isUnanswered(tc.err); got != tc.want {
				t.Errorf("isUnanswered(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

// dropConnection closes the connection without writing a response, which is
// what the caller sees when a connection dies before it can carry one.
func dropConnection(t *testing.T, w http.ResponseWriter) {
	t.Helper()

	conn, _, err := w.(http.Hijacker).Hijack()
	if err != nil {
		t.Errorf("hijack: %v", err)
		return
	}
	_ = conn.Close()
}

// writeData writes a success envelope around a raw JSON document.
func writeData(w http.ResponseWriter, data string) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(w, `{"data":`+data+`}`)
}

func TestNewRequiresASocket(t *testing.T) {
	if _, err := New(Options{}); err == nil {
		t.Fatal("New with no socket succeeded")
	}
}

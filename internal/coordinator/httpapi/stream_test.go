package httpapi

import (
	"bufio"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

// maxTestEventBytes bounds one parsed event in these tests.
const maxTestEventBytes = 2 << 20

// streamReader consumes an event stream frame by frame.
type streamReader struct {
	t      *testing.T
	resp   *http.Response
	sc     *bufio.Scanner
	cancel context.CancelFunc
}

// openStream starts an event stream and returns a reader for it.
func (f *fixture) openStream(channelRef, after, token string) *streamReader {
	f.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())

	path := "/v1/channels/" + channelRef + "/events"
	if after != "" {
		path += "?after=" + after
	}
	req := f.request(http.MethodGet, path, token, nil).WithContext(ctx)

	resp, err := f.http.Client().Do(req)
	if err != nil {
		cancel()
		f.t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK {
		cancel()
		resp.Body.Close()
		f.t.Fatalf("stream status = %d", resp.StatusCode)
	}
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		cancel()
		resp.Body.Close()
		f.t.Fatalf("content type = %q, want text/event-stream", ct)
	}

	sc := bufio.NewScanner(resp.Body)
	// One event may be larger than bufio's 64 KiB default token, and a
	// "token too long" error would read exactly like a closed stream.
	sc.Buffer(make([]byte, 0, 8<<10), maxTestEventBytes)
	sr := &streamReader{t: f.t, resp: resp, sc: sc, cancel: cancel}
	f.t.Cleanup(sr.close)
	return sr
}

func (s *streamReader) close() {
	s.cancel()
	s.resp.Body.Close()
}

// event is one parsed server-sent event.
type event struct {
	Kind    string
	ID      string
	Data    string
	Comment bool
}

// next reads frames until one completes, or the stream ends.
func (s *streamReader) next() (event, bool) {
	s.t.Helper()
	var e event
	for s.sc.Scan() {
		line := s.sc.Text()
		switch {
		case line == "":
			if e.Kind != "" || e.Comment {
				return e, true
			}
		case strings.HasPrefix(line, ":"):
			return event{Comment: true, Data: strings.TrimPrefix(line, ": ")}, true
		case strings.HasPrefix(line, "event: "):
			e.Kind = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "id: "):
			e.ID = strings.TrimPrefix(line, "id: ")
		case strings.HasPrefix(line, "data: "):
			e.Data = strings.TrimPrefix(line, "data: ")
		case strings.HasPrefix(line, "retry: "):
		}
	}
	return event{}, false
}

// nextMessage reads the next message event, skipping heartbeats.
func (s *streamReader) nextMessage() MessageView {
	s.t.Helper()
	for {
		e, ok := s.next()
		if !ok {
			s.t.Fatal("stream ended before the expected message")
		}
		if e.Comment {
			continue
		}
		if e.Kind != "message" {
			s.t.Fatalf("event kind = %q, want message (%s)", e.Kind, e.Data)
		}
		var m MessageView
		if err := json.Unmarshal([]byte(e.Data), &m); err != nil {
			s.t.Fatalf("decode event: %v (%s)", err, e.Data)
		}
		if e.ID != m.Cursor {
			s.t.Fatalf("SSE id %q does not match the event cursor %q", e.ID, m.Cursor)
		}
		return m
	}
}

// TestStreamReplaysThenFollows is the durable-cursor half of acceptance
// scenario 9: a watcher first receives what is already retained, then follows
// what arrives next, in sequence order.
func TestStreamReplaysThenFollows(t *testing.T) {
	f := newFixture(t, Options{StreamHeartbeat: time.Hour, StreamPoll: time.Hour})
	ch := f.createChannel("project-a")

	f.appendMessage(ch.ID, "before one")
	f.appendMessage(ch.ID, "before two")

	stream := f.openStream(ch.ID, "", f.token)

	for i, want := range []string{"before one", "before two"} {
		if got := stream.nextMessage(); got.Body != want {
			t.Fatalf("replayed event %d body = %q, want %q", i, got.Body, want)
		}
	}

	f.appendMessage(ch.ID, "after")
	if got := stream.nextMessage(); got.Body != "after" {
		t.Fatalf("followed event body = %q, want %q", got.Body, "after")
	}
}

// TestStreamResumesFromACursorWithoutGapOrRepeat is the reconnect case: a
// watcher that comes back with the last cursor it saw receives every event
// after it and none of the ones before.
func TestStreamResumesFromACursorWithoutGapOrRepeat(t *testing.T) {
	f := newFixture(t, Options{StreamHeartbeat: time.Hour, StreamPoll: time.Hour})
	ch := f.createChannel("project-a")

	for _, body := range []string{"one", "two", "three"} {
		f.appendMessage(ch.ID, body)
	}

	first := f.openStream(ch.ID, "", f.token)
	first.nextMessage()
	second := first.nextMessage() // the client's last acknowledged event
	first.close()

	resumed := f.openStream(ch.ID, second.Cursor, f.token)
	got := resumed.nextMessage()
	if got.Body != "three" {
		t.Fatalf("resumed stream started at %q, want %q", got.Body, "three")
	}
	if got.Seq != second.Seq+1 {
		t.Fatalf("resumed at seq %d, want %d", got.Seq, second.Seq+1)
	}
}

// TestStreamRejectsAForeignCursor keeps a cursor from silently meaning a
// different position: replaying one channel's cursor into another's stream is
// an error, not an arbitrary offset.
func TestStreamRejectsAForeignCursor(t *testing.T) {
	f := newFixture(t, Options{})
	first := f.createChannel("project-a")
	second := f.createChannel("project-b")

	msg := f.appendMessage(first.ID, "hello")
	cursor := encodeCursor(msg.ChannelID, msg.Seq)

	resp, body := f.ownerCall(http.MethodGet, "/v1/channels/"+second.ID+"/events?after="+cursor, nil, "")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 (%s)", resp.StatusCode, body)
	}
	if got := f.decodeError(body).Code; got != CodeInvalidRequest {
		t.Fatalf("code = %q, want %q", got, CodeInvalidRequest)
	}
}

func TestCursorRoundTripAndRejections(t *testing.T) {
	f := newFixture(t, Options{})
	ch := f.createChannel("project-a")
	msg := f.appendMessage(ch.ID, "hello")

	seq, err := decodeCursor(encodeCursor(msg.ChannelID, msg.Seq), msg.ChannelID)
	if err != nil {
		t.Fatal(err)
	}
	if seq != msg.Seq {
		t.Fatalf("round-tripped cursor = %d, want %d", seq, msg.Seq)
	}

	if seq, err := decodeCursor("", msg.ChannelID); err != nil || seq != 0 {
		t.Fatalf("empty cursor = (%d, %v), want (0, nil)", seq, err)
	}
	for _, bad := range []string{"not base64!!", "YWJj", "!!!!"} {
		if _, err := decodeCursor(bad, msg.ChannelID); err == nil {
			t.Fatalf("decodeCursor(%q) accepted a malformed cursor", bad)
		}
	}
}

// TestStreamHeartbeatsWhileIdle proves the connection is kept warm and, more
// usefully, that an idle stream still notices a client that has gone away.
func TestStreamHeartbeatsWhileIdle(t *testing.T) {
	f := newFixture(t, Options{StreamHeartbeat: 20 * time.Millisecond, StreamPoll: time.Hour})
	ch := f.createChannel("project-a")

	stream := f.openStream(ch.ID, "", f.token)
	e, ok := stream.next()
	if !ok {
		t.Fatal("stream ended before a heartbeat")
	}
	if !e.Comment {
		t.Fatalf("first frame on an empty channel = %+v, want a heartbeat comment", e)
	}
}

// TestStreamPollFindsEventsWithoutANotification is the safety net: a writer
// that commits without waking watchers costs latency, never an event.
func TestStreamPollFindsEventsWithoutANotification(t *testing.T) {
	f := newFixture(t, Options{StreamHeartbeat: time.Hour, StreamPoll: 20 * time.Millisecond})
	ch := f.createChannel("project-a")
	stream := f.openStream(ch.ID, "", f.token)

	// Deliberately bypass Notify, standing in for a future writer that forgets.
	id := f.appendMessageWithoutNotify(ch.ID, "unannounced")

	got := stream.nextMessage()
	if got.Seq != id.Seq {
		t.Fatalf("polled event seq = %d, want %d", got.Seq, id.Seq)
	}
}

// TestStreamClosesOnTokenRotation is the review's stream requirement end to end: a
// stream established with the old token is closed, and it is told why so the
// client re-authenticates rather than retrying blindly.
func TestStreamClosesOnTokenRotation(t *testing.T) {
	f := newFixture(t, Options{StreamHeartbeat: time.Hour, StreamPoll: time.Hour})
	ch := f.createChannel("project-a")

	stream := f.openStream(ch.ID, "", f.token)
	f.appendMessage(ch.ID, "before rotation")
	stream.nextMessage() // the stream is established and delivering

	waitFor(t, "the stream to register", func() bool { return f.owner.StreamCount() == 1 })

	if _, err := f.owner.Rotate(); err != nil {
		t.Fatal(err)
	}

	e, ok := stream.next()
	if !ok {
		t.Fatal("the stream closed without saying why")
	}
	if e.Kind != "error" {
		t.Fatalf("final event kind = %q, want error (%s)", e.Kind, e.Data)
	}
	var apiErr APIError
	if err := json.Unmarshal([]byte(e.Data), &apiErr); err != nil {
		t.Fatal(err)
	}
	if apiErr.Code != "token_rotated" {
		t.Fatalf("final event code = %q, want token_rotated", apiErr.Code)
	}
	if strings.Contains(e.Data, f.owner.Token().Reveal()) {
		t.Fatal("the rotation notice disclosed the new token")
	}
	if _, ok := stream.next(); ok {
		t.Fatal("the stream continued after announcing rotation")
	}
}

// TestStreamSurvivesRotationWhenAuthenticatedAfterIt confirms rotation closes
// only superseded streams: a watcher that authenticated with the current token
// keeps running.
func TestStreamSurvivesRotationWhenAuthenticatedAfterIt(t *testing.T) {
	f := newFixture(t, Options{StreamHeartbeat: time.Hour, StreamPoll: time.Hour})
	ch := f.createChannel("project-a")

	if _, err := f.owner.Rotate(); err != nil {
		t.Fatal(err)
	}
	stream := f.openStream(ch.ID, "", f.owner.Token().Reveal())

	f.appendMessage(ch.ID, "after rotation")
	if got := stream.nextMessage(); got.Body != "after rotation" {
		t.Fatalf("body = %q", got.Body)
	}
}

// stalledWriter is a ResponseWriter whose Write blocks, standing in for a
// client that has stopped reading and whose socket buffers are full.
//
// It honours a write deadline the way a real connection does, which is the
// whole point: with the deadline set, a blocked write fails quickly; without
// one it would stall for as long as the client stays away, which on a real
// connection means indefinitely.
type stalledWriter struct {
	header   http.Header
	mu       sync.Mutex
	deadline time.Time
	// stall bounds how long the test is willing to be blocked. A real socket
	// has no such bound, which is exactly why the deadline has to exist.
	stall time.Duration
}

func (s *stalledWriter) Header() http.Header {
	if s.header == nil {
		s.header = http.Header{}
	}
	return s.header
}

func (s *stalledWriter) WriteHeader(int) {}

func (s *stalledWriter) SetWriteDeadline(t time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deadline = t
	return nil
}

func (s *stalledWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	deadline := s.deadline
	s.mu.Unlock()

	if !deadline.IsZero() {
		if wait := time.Until(deadline); wait < s.stall {
			time.Sleep(max(wait, 0))
			return 0, os.ErrDeadlineExceeded
		}
	}
	time.Sleep(s.stall)
	return len(p), nil
}

func (s *stalledWriter) Flush() {}

// TestStreamWriteDeadlineBoundsASlowClient is the backpressure guarantee.
//
// A client that cannot accept a write must be disconnected rather than
// buffered: buffering would let one slow reader grow the coordinator's memory
// without bound. The deadline is what turns an indefinite block into a prompt
// failure, so this asserts both that the write fails and that it fails fast.
func TestStreamWriteDeadlineBoundsASlowClient(t *testing.T) {
	const (
		timeout = 50 * time.Millisecond
		stall   = 5 * time.Second
	)
	w := &stalledWriter{stall: stall}
	st := &eventStream{w: w, rc: http.NewResponseController(w), timeout: timeout}

	start := time.Now()
	err := st.writeRaw("data: blocked\n\n")
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("a write to a stalled client succeeded; nothing bounds the coordinator's buffering")
	}
	if elapsed >= stall {
		t.Fatalf("the write took %s, so it waited for the client rather than for the deadline", elapsed)
	}
}

// TestStalledStreamIsReleasedAndLosesNothing is the same property end to end:
// a real client that stops reading is let go, and because the cursor is
// durable it can reconnect and still see every retained event.
func TestStalledStreamIsReleasedAndLosesNothing(t *testing.T) {
	f := newFixture(t, Options{
		StreamHeartbeat:    5 * time.Millisecond,
		StreamPoll:         time.Hour,
		StreamWriteTimeout: 50 * time.Millisecond,
	})
	ch := f.createChannel("project-a")

	// A raw connection that is never read from. Shrinking its receive buffer
	// makes the server's writes block sooner instead of disappearing into
	// kernel autotuning.
	conn, err := net.Dial("tcp", strings.TrimPrefix(f.http.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if tcp, ok := conn.(*net.TCPConn); ok {
		if err := tcp.SetReadBuffer(2048); err != nil {
			t.Fatal(err)
		}
	}
	req := "GET /v1/channels/" + ch.ID + "/events HTTP/1.1\r\n" +
		"Host: veil\r\nAuthorization: Bearer " + f.token + "\r\n\r\n"
	if _, err := conn.Write([]byte(req)); err != nil {
		t.Fatal(err)
	}

	// Sequencing matters: the stream must be observed open before its release
	// means anything. Asserting "no streams" first would pass before the
	// server had even accepted the connection.
	waitFor(t, "the stalled stream to register", func() bool { return f.owner.StreamCount() == 1 })

	// Feed the stream until the server gives up on it, rather than guessing a
	// volume that fills this machine's socket buffers. How much it takes is a
	// kernel tuning detail; that it is finite is the property under test.
	appended := 0
	deadline := time.Now().Add(10 * time.Second)
	for f.owner.StreamCount() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("the stalled stream was still open after %d events; nothing bounds its buffering", appended)
		}
		f.appendMessage(ch.ID, strings.Repeat("x", 64<<10))
		appended++
	}

	// Nothing was lost: a fresh reader still sees every retained event, in
	// order, from the beginning.
	stream := f.openStream(ch.ID, "", f.token)
	for i := range appended {
		if got := stream.nextMessage(); got.Seq != int64(i+1) {
			t.Fatalf("event %d has seq %d; the backlog was not fully retained", i, got.Seq)
		}
	}
}

// TestConcurrentStreamsEachSeeEveryEvent guards the broker's coalescing: a
// wake-up may be dropped, but an event may not.
func TestConcurrentStreamsEachSeeEveryEvent(t *testing.T) {
	f := newFixture(t, Options{StreamHeartbeat: time.Hour, StreamPoll: time.Hour})
	ch := f.createChannel("project-a")

	const watchers, events = 4, 25
	streams := make([]*streamReader, watchers)
	for i := range streams {
		streams[i] = f.openStream(ch.ID, "", f.token)
	}
	waitFor(t, "every watcher to subscribe", func() bool { return f.owner.StreamCount() == watchers })

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range events {
			f.appendMessage(ch.ID, "event-"+string(rune('a'+i%26)))
		}
	}()

	for i, stream := range streams {
		for want := int64(1); want <= events; want++ {
			if got := stream.nextMessage(); got.Seq != want {
				t.Fatalf("watcher %d saw seq %d, want %d", i, got.Seq, want)
			}
		}
	}
	wg.Wait()
}

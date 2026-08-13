package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/auth"
	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// streamPageLimit bounds how many retained events one read returns.
//
// It exists so that a watcher reconnecting to a long channel catches up in
// bounded steps instead of materialising the whole history in memory, and so
// that a single query cannot hold the coordinator's one database connection
// for an unbounded time.
const streamPageLimit = 200

// handleChannelEvents serves a channel's event stream as server-sent events.
//
// The shape of the loop is the design decision worth understanding. Events are
// always read from the store at the client's durable cursor; the in-process
// broker only says "look again". That is what makes the plan's
// "without dropping retained events silently" structurally true rather than
// carefully maintained: there is no buffer between the database and the wire
// that could overflow, so a coalesced, duplicated, or missed notification
// costs latency and never an event.
//
// Three things end a stream: the client disconnects, the coordinator shuts
// down, or the owner token that authorized it is rotated. The last one
// is announced before the connection closes so the client knows to
// re-authenticate rather than to retry blindly.
func (s *Server) handleChannelEvents(w http.ResponseWriter, r *http.Request) {
	ch, err := s.svc.Channel(r.Context(), r.PathValue("ref"))
	if err != nil {
		fail(w, s.log, r, err)
		return
	}

	// A cursor may arrive as ?after= or, from an EventSource client
	// reconnecting on its own, as Last-Event-ID. Both name the same position.
	raw := r.URL.Query().Get("after")
	if raw == "" {
		raw = r.Header.Get("Last-Event-ID")
	}
	after, err := decodeCursor(raw, ch.ID)
	if err != nil {
		fail(w, s.log, r, err)
		return
	}

	// Everything that could fail with a JSON error has now happened. Once the
	// 200 and the event-stream content type are written, an error can only be
	// reported inside the stream.
	ctx, cancel := context.WithCancelCause(r.Context())
	defer cancel(nil)
	release := s.svc.Owner().RegisterStream(generationFrom(r.Context()), cancel)
	defer release()

	wake, unsubscribe := s.svc.Subscribe(ch.ID)
	defer unsubscribe()

	st := &eventStream{
		w:       w,
		rc:      http.NewResponseController(w),
		timeout: s.opts.StreamWriteTimeout,
	}
	st.begin()

	// The rotation notice is deferred rather than written at the one place
	// that observes the cancellation, because there is more than one such
	// place: a store read in flight when the token is rotated returns a
	// cancelled-context error, and returning from there would close the
	// stream without ever saying why. Keying on the cancellation cause covers
	// every exit path and stays silent for an ordinary disconnect.
	//
	// This defer is registered after cancel and release so it runs before
	// them, while the cause is unambiguous.
	defer func() {
		if errors.Is(context.Cause(ctx), auth.ErrTokenRotated) {
			st.writeError("token_rotated",
				"the owner token was rotated; reconnect with the new token")
		}
	}()

	heartbeat := time.NewTicker(s.opts.StreamHeartbeat)
	defer heartbeat.Stop()
	poll := time.NewTicker(s.opts.StreamPoll)
	defer poll.Stop()

	for {
		// Drain everything retained past the cursor before waiting again. A
		// full page means there is more, so loop without waiting rather than
		// sleeping between pages while a backlog drains.
		for {
			events, err := s.svc.ChannelEventsSince(ctx, ch.ID, after, streamPageLimit)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				s.log.Error("event stream read failed", "channel", ch.ID, "err", err)
				st.writeError("read_failed", "the coordinator could not read retained events")
				return
			}
			for _, m := range events {
				if err := st.writeMessage(m); err != nil {
					// A write failure is a disconnected or hopelessly slow
					// client. Nothing is lost: the cursor it last received is
					// durable, so a reconnect resumes exactly where this
					// stream stopped.
					s.log.Debug("event stream client disconnected",
						"channel", ch.ID, "seq", m.Seq, "err", err)
					return
				}
				after = m.Seq
			}
			if len(events) < streamPageLimit {
				break
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-wake:
		case <-poll.C:
			// The broker is the delivery signal; this is the safety net for a
			// writer that commits without notifying. It costs one query per
			// interval and converts a lost notification from "the stream
			// stops" into "the stream is late".
		case <-heartbeat.C:
			if err := st.writeComment("heartbeat"); err != nil {
				return
			}
		}
	}
}

// eventStream writes the server-sent-event framing.
type eventStream struct {
	w       http.ResponseWriter
	rc      *http.ResponseController
	timeout time.Duration
}

// begin sends the SSE response headers and the reconnect hint.
func (e *eventStream) begin() {
	h := e.w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	// Nothing should sit between a client and a Unix socket, but an
	// intermediary that does buffer would turn a live stream into a stalled
	// one, and this is the conventional way to ask it not to.
	h.Set("X-Accel-Buffering", "no")
	e.w.WriteHeader(http.StatusOK)
	_ = e.writeRaw("retry: 3000\n\n")
}

// writeMessage sends one channel event.
func (e *eventStream) writeMessage(m model.Message) error {
	payload, err := json.Marshal(messageView(m))
	if err != nil {
		return fmt.Errorf("encode event: %w", err)
	}
	// The id line is the durable cursor: an EventSource client replays it as
	// Last-Event-ID on reconnect without the application having to track it.
	// JSON encoding leaves no raw newline in the payload, so a single data
	// line is always well-formed framing.
	return e.writeRaw("id: " + encodeCursor(m.ChannelID, m.Seq) + "\n" +
		"event: message\n" +
		"data: " + string(payload) + "\n\n")
}

// writeError sends a terminal in-stream error. It is best effort: the
// connection is ending either way.
func (e *eventStream) writeError(code, message string) {
	payload, err := json.Marshal(APIError{Code: code, Message: message})
	if err != nil {
		return
	}
	_ = e.writeRaw("event: error\ndata: " + string(payload) + "\n\n")
}

// writeComment sends an SSE comment, which clients ignore. It keeps the
// connection warm and, more usefully, detects a client that has gone away
// during a quiet period instead of leaving the goroutine parked forever.
func (e *eventStream) writeComment(text string) error {
	return e.writeRaw(": " + text + "\n\n")
}

// writeRaw writes a framed chunk under a deadline and flushes it.
//
// The deadline is the backpressure policy. A client that cannot accept this
// write within the timeout is disconnected rather than buffered: buffering
// would let one slow reader grow the coordinator's memory without bound, and
// the durable cursor means disconnecting costs the client a reconnect and
// nothing else.
func (e *eventStream) writeRaw(s string) error {
	if e.timeout > 0 {
		if err := e.rc.SetWriteDeadline(time.Now().Add(e.timeout)); err != nil &&
			!errors.Is(err, http.ErrNotSupported) {
			return err
		}
	}
	if _, err := io.WriteString(e.w, s); err != nil {
		return err
	}
	if err := e.rc.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
		return err
	}
	return nil
}

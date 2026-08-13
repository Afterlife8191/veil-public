package client

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/Afterlife8191/veil-public/internal/coordinator/httpapi"
)

// maxEventBytes bounds one server-sent event.
//
// A stream is a long-lived read from a process this client does not control,
// so the framing needs a limit of its own: without one, a coordinator emitting
// a line that never ends would grow the client's buffer without bound.
const maxEventBytes = 1 << 20

// StreamChannelEvents follows a channel's events, calling fn for each one.
//
// It returns when the context is cancelled, when the coordinator closes the
// stream, or when fn returns an error. A caller that wants to resume passes
// the Cursor of the last event it handled as after; the cursor is durable, so
// resuming loses nothing and repeats nothing.
//
// An in-stream error record — the coordinator announcing a token rotation, for
// instance — is returned as an *Error, so a caller can distinguish "the server
// ended this deliberately and told me why" from a dropped connection.
func (c *Client) StreamChannelEvents(
	ctx context.Context, ref, after string, fn func(httpapi.MessageView) error,
) error {
	q := url.Values{}
	if after != "" {
		q.Set("after", after)
	}
	// No per-request timeout: the caller's context is the only bound on a
	// stream that is supposed to stay open.
	req, err := c.newRequest(ctx, http.MethodGet, "/v1/channels/"+url.PathEscape(ref)+"/events", q, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "text/event-stream")
	if after != "" {
		req.Header.Set("Last-Event-ID", after)
	}

	resp, err := c.http.Do(req)
	if err != nil {
		if isNoListener(err) {
			return fmt.Errorf("%w at %s", ErrNotRunning, c.socket)
		}
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		// A failed stream request answers with the ordinary JSON envelope,
		// because the failure happens before the response becomes a stream.
		var envelope struct {
			Error httpapi.APIError `json:"error"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&envelope)
		return &Error{Status: resp.StatusCode, API: envelope.Error}
	}

	return readEvents(resp.Body, fn)
}

// readEvents parses the server-sent-event framing.
func readEvents(r interface{ Read([]byte) (int, error) }, fn func(httpapi.MessageView) error) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 8<<10), maxEventBytes)

	var (
		eventType string
		data      strings.Builder
	)
	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == "":
			// A blank line dispatches the accumulated event.
			if err := dispatch(eventType, data.String(), fn); err != nil {
				return err
			}
			eventType, data = "", strings.Builder{}
		case strings.HasPrefix(line, ":"):
			// A comment. Heartbeats arrive this way; they exist to prove the
			// connection is alive and carry nothing to act on.
		default:
			field, value, _ := strings.Cut(line, ":")
			value = strings.TrimPrefix(value, " ")
			switch field {
			case "event":
				eventType = value
			case "data":
				if data.Len() > 0 {
					data.WriteByte('\n')
				}
				data.WriteString(value)
			case "id", "retry":
				// The cursor is carried inside the event payload as well, and
				// the reconnect hint is for browser EventSource clients.
			}
		}
	}
	return sc.Err()
}

// dispatch delivers one complete event.
func dispatch(eventType, data string, fn func(httpapi.MessageView) error) error {
	if data == "" {
		return nil
	}
	switch eventType {
	case "message":
		var m httpapi.MessageView
		if err := json.Unmarshal([]byte(data), &m); err != nil {
			return fmt.Errorf("decode stream event: %w", err)
		}
		return fn(m)
	case "error":
		var apiErr httpapi.APIError
		if err := json.Unmarshal([]byte(data), &apiErr); err != nil {
			return fmt.Errorf("decode stream error: %w", err)
		}
		return &Error{Status: http.StatusOK, API: apiErr}
	default:
		// An unrecognised event type is a coordinator newer than this client.
		// Ignoring it is the forward-compatible choice; the stream's own
		// contract says a client acts on the types it knows.
		return nil
	}
}

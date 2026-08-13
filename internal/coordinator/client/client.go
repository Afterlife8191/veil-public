// Package client is the Unix-socket API client every Veil CLI command uses.
//
// It exists so that the CLI, the Phase 2 TUI, and the Phase 3 GUI reach the
// coordinator the same way: commands depend on this
// package and never on service or store. That is what keeps the one-path rule
// — a single business-rule path — true by construction rather than by review.
//
// The wire types are httpapi's. A client that redeclared them would be free to
// drift from the contract it is supposed to be testing.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"syscall"
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/auth"
	"github.com/Afterlife8191/veil-public/internal/coordinator/httpapi"
	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/paths"
)

// ErrNotRunning reports a socket with no coordinator behind it.
var ErrNotRunning = errors.New("no coordinator is running")

// defaultTimeout bounds an ordinary request. Streams are exempt: they are
// long-lived by design and are bounded by their context instead.
const defaultTimeout = 30 * time.Second

// socketHost is the Host header for requests over the socket.
//
// The socket has no hostname, but HTTP requires one and Go requires a parseable
// URL. It is a fixed placeholder so nothing downstream is tempted to read a
// real name out of it.
const socketHost = "veil"

// Options configure a Client.
type Options struct {
	// Socket is the coordinator's Unix socket. Required.
	Socket string
	// Token is the owner token. When empty it is read from TokenPath.
	Token string
	// TokenPath is the owner token file. Empty when Token is supplied
	// directly, or when only unauthenticated-local endpoints will be used.
	TokenPath string
	// Timeout bounds an ordinary request. Zero uses the default.
	Timeout time.Duration
}

// Client talks to one coordinator.
type Client struct {
	http    *http.Client
	token   string
	timeout time.Duration
	socket  string
}

// New builds a client for the coordinator at opts.Socket.
//
// A missing or unreadable token is not an error here. the design allows the data-free
// health and version endpoints to answer without one, which is exactly what
// `daemon status` falls back to when the token cannot be read — so the token is
// resolved eagerly but its absence is only reported when an owner call is
// actually made.
func New(opts Options) (*Client, error) {
	if opts.Socket == "" {
		return nil, errors.New("client requires a coordinator socket path")
	}
	if opts.Timeout <= 0 {
		opts.Timeout = defaultTimeout
	}

	token := opts.Token
	if token == "" && opts.TokenPath != "" {
		if owner, err := auth.Load(opts.TokenPath); err == nil {
			token = owner.Token().Reveal()
		}
	}

	socket := opts.Socket
	return &Client{
		http: &http.Client{
			Transport: &http.Transport{
				DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
					return (&net.Dialer{}).DialContext(ctx, "unix", socket)
				},
				// One coordinator, one socket: connection pooling across
				// non-existent hosts buys nothing and only complicates the
				// shutdown path.
				MaxIdleConns:    2,
				IdleConnTimeout: 30 * time.Second,
			},
			// No client-wide timeout: it would also apply to event streams,
			// which are supposed to last. Ordinary calls get a per-request
			// deadline instead.
		},
		token:   token,
		timeout: opts.Timeout,
		socket:  socket,
	}, nil
}

// NewFromPaths builds a client from resolved storage locations.
func NewFromPaths(p paths.Paths) (*Client, error) {
	return New(Options{Socket: p.Socket, TokenPath: p.Token})
}

// HasToken reports whether an owner token was resolved. `daemon status` uses
// it to choose between the owner snapshot and the data-free fallback.
func (c *Client) HasToken() bool { return c.token != "" }

// Error is a failed API call.
type Error struct {
	Status int
	API    httpapi.APIError
}

func (e *Error) Error() string {
	return fmt.Sprintf("veil coordinator: %s (%s)", e.API.Message, e.API.Code)
}

// Code returns the stable error code, for callers that branch on it.
func (e *Error) Code() string { return e.API.Code }

// do performs a request and decodes the success envelope into out. It also
// returns the page descriptor, which is nil for a response that has none.
func (c *Client) do(req *http.Request, out any) (*http.Response, *httpapi.PageInfo, error) {
	resp, err := c.http.Do(req)
	if err != nil {
		if isNoListener(err) {
			return nil, nil, fmt.Errorf("%w at %s", ErrNotRunning, c.socket)
		}
		return nil, nil, err
	}
	defer resp.Body.Close()

	// Bound the response so a malfunctioning coordinator cannot exhaust a
	// client's memory. The cap is generous next to any single resource.
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return nil, nil, fmt.Errorf("read response: %w", err)
	}

	if resp.StatusCode >= 400 {
		apiErr := httpapi.APIError{Code: "unknown", Message: string(body)}
		var envelope struct {
			Error httpapi.APIError `json:"error"`
		}
		if json.Unmarshal(body, &envelope) == nil && envelope.Error.Code != "" {
			apiErr = envelope.Error
		}
		return resp, nil, &Error{Status: resp.StatusCode, API: apiErr}
	}
	if out == nil {
		return resp, nil, nil
	}

	var envelope struct {
		Data json.RawMessage   `json:"data"`
		Page *httpapi.PageInfo `json:"page"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return resp, nil, fmt.Errorf("decode response: %w", err)
	}
	if err := json.Unmarshal(envelope.Data, out); err != nil {
		return resp, nil, fmt.Errorf("decode response data: %w", err)
	}
	return resp, envelope.Page, nil
}

// get performs an ordinary authenticated GET.
func (c *Client) get(ctx context.Context, path string, query url.Values, out any) (*httpapi.PageInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	req, err := c.newRequest(ctx, http.MethodGet, path, query, nil)
	if err != nil {
		return nil, err
	}
	_, page, err := c.do(req, out)
	return page, err
}

// post performs a durable-replay request, which always carries an idempotency
// key.
//
// An empty key is filled in here rather than rejected: the design requires the key to
// be client-generated, and a caller that has no retry semantics of its own
// still must not be able to send a mutation without one. Note what that means
// for replay: a caller that passes no key gets a fresh one on every call, so it
// never replays. Replay is reachable only by a caller that supplies and reuses
// its own key, which is the only way it could be — a key the client invented
// cannot identify a retry of something the caller did earlier.
func (c *Client) post(ctx context.Context, path string, key model.IdempotencyKey, body, out any) (*http.Response, error) {
	if key == "" {
		key = model.IdempotencyKey(model.NewID().String())
	}
	return c.send(ctx, path, key, body, out)
}

// postControl performs a control-plane request, which carries no idempotency
// key at all.
//
// The coordinator rejects the header on these routes rather than accepting one
// it will not honour, so sending one would be a client-side bug that
// turns every control call into a 400.
func (c *Client) postControl(ctx context.Context, path string, body, out any) (*http.Response, error) {
	return c.send(ctx, path, "", body, out)
}

// send performs a POST, attaching an idempotency key only when one is given.
func (c *Client) send(ctx context.Context, path string, key model.IdempotencyKey, body, out any) (*http.Response, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	var payload io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("encode request: %w", err)
		}
		payload = bytes.NewReader(encoded)
	}
	req, err := c.newRequest(ctx, http.MethodPost, path, nil, payload)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key.String())
	}
	resp, _, err := c.do(req, out)
	return resp, err
}

func (c *Client) newRequest(ctx context.Context, method, path string, query url.Values, body io.Reader) (*http.Request, error) {
	u := url.URL{Scheme: "http", Host: socketHost, Path: path}
	if len(query) > 0 {
		u.RawQuery = query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), body)
	if err != nil {
		return nil, err
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	req.Header.Set("Accept", "application/json")
	return req, nil
}

// isNoListener reports a dial failure that proves nothing is serving, as
// opposed to one that only proves this process could not reach whatever is.
//
// Only two causes are evidence of absence: no socket at the path, and a socket
// with nothing accepting behind it. Everything else a dial can fail with —
// permission denial, a timeout, exhausted descriptors — leaves the question
// unanswered, and answering it anyway is an earlier review finding: a socket
// chmod'ed to 000 made `veil daemon stop` report success while the coordinator
// it failed to reach stayed alive. `stop` converts this into exit 0, so a
// false positive here is a lie about the state of a live process.
func isNoListener(err error) bool {
	var opErr *net.OpError
	if !errors.As(err, &opErr) || opErr.Op != "dial" {
		return false
	}
	var errno syscall.Errno
	if !errors.As(opErr.Err, &errno) {
		return false
	}
	return errno == syscall.ENOENT || errno == syscall.ECONNREFUSED
}

// Health reads the unauthenticated-local readiness endpoint.
func (c *Client) Health(ctx context.Context) (httpapi.HealthView, error) {
	var out httpapi.HealthView
	_, err := c.get(ctx, "/v1/health", nil, &out)
	return out, err
}

// Version reads the unauthenticated-local protocol endpoint.
func (c *Client) Version(ctx context.Context) (httpapi.VersionView, error) {
	var out httpapi.VersionView
	_, err := c.get(ctx, "/v1/version", nil, &out)
	return out, err
}

// Status reads the owner's operational snapshot.
func (c *Client) Status(ctx context.Context) (httpapi.StatusView, error) {
	var out httpapi.StatusView
	_, err := c.get(ctx, "/v1/status", nil, &out)
	return out, err
}

// Stop asks the coordinator to shut down.
//
// Control-plane, so it takes no idempotency key: shutdown happens once per
// process. Per the design only a *concurrent* repeat shares the acknowledgement; a
// later one finds no listener, because Shutdown closes it before draining.
// Stop is the one call that builds its own request rather than going through
// postControl, because the contract above is only true if the caller reaches a
// listener or provably fails to. Three things are needed, and none of them is
// sufficient alone:
//
// - Close on the request, so this connection is never pooled. A repeat handed
// the acknowledged connection meets the coordinator as Shutdown closes it
// and gets a bare EOF (an earlier review finding). Discarding idle connections
// afterwards cannot cover this one: the transport pools from its read loop,
// after Do returns, so the discard can lose that race — an EOF once in
// ~150 runs.
// - Discarding the idle pool once the coordinator has acknowledged, because a
// connection left by an earlier call on this client is just as reusable and
// just as doomed.
// - Retrying a round trip that produced no response at all, on a fresh
// connection. Two races put an unanswered connection in the caller's hands
// however carefully the pool is managed: a dial can be accepted an instant
// before the listener closes and then destroyed without carrying a request,
// and a pooled connection from an earlier call can be closed by the server
// as this request goes out. Neither is distinguishable from the other, and
// neither is one of the two outcomes the design defines (an earlier review finding).
//
// Retrying a POST is safe *here* and would not be elsewhere: stop is
// control-plane and repeat-safe by construction — shutdown runs once per
// process behind a sync.Once — so a second attempt can only return the shared
// acknowledgement or conclusive absence. It never converts an unanswered
// request into success, which is the thing that must not happen: the retry
// asks the coordinator again rather than assuming what it would have said.
func (c *Client) Stop(ctx context.Context) (httpapi.StopView, error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	var lastErr error
	for attempt := range stopAttempts {
		req, err := c.newRequest(ctx, http.MethodPost, "/v1/daemon/stop", nil, nil)
		if err != nil {
			return httpapi.StopView{}, err
		}
		req.Close = true

		var out httpapi.StopView
		_, _, lastErr = c.do(req, &out)
		if lastErr == nil {
			c.http.CloseIdleConnections()
			return out, nil
		}

		if !isUnanswered(lastErr) || ctx.Err() != nil || attempt == stopAttempts-1 {
			break
		}
		// The failed connection is gone, but a sibling left idle by an earlier
		// call may be about to fail the same way. Retry from a clean pool.
		c.http.CloseIdleConnections()
	}
	return httpapi.StopView{}, lastErr
}

// stopAttempts bounds Stop's retries. The races it covers are one-shot — after
// either of them the listener is closed, so the next dial is refused and the
// answer is conclusive — so a second attempt is enough and a third is margin.
// Beyond that, a coordinator that keeps dropping connections is a fault to
// report, not to keep asking.
const stopAttempts = 3

// isUnanswered reports a round trip that produced no response: the connection
// failed, and what the coordinator did with the request — if it ever saw it —
// is unknown. Only such a failure may be retried.
//
// The test is structural rather than a list of errno values. An error that
// carries a *url.Error came from the round trip itself; a rejected request, a
// malformed body, and a decode failure do not, and neither does ErrNotRunning,
// which is an answer rather than the absence of one. Context errors are the
// caller's own deadline and mean the budget for asking again is gone.
func isUnanswered(err error) bool {
	if errors.Is(err, ErrNotRunning) || errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var apiErr *Error
	if errors.As(err, &apiErr) {
		return false
	}
	// A dial that failed never sent the request, and a second one fails the
	// same way. The ambiguity this covers is the opposite case: a connection
	// that was established and then died before it could carry an answer.
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return false
	}
	var urlErr *url.Error
	return errors.As(err, &urlErr)
}

// Logs reads the tail of the coordinator log.
func (c *Client) Logs(ctx context.Context, lines int) (httpapi.LogsView, error) {
	q := url.Values{}
	if lines > 0 {
		q.Set("lines", strconv.Itoa(lines))
	}
	var out httpapi.LogsView
	_, err := c.get(ctx, "/v1/daemon/logs", q, &out)
	return out, err
}

// RotateToken installs a new owner token. The response carries the generation,
// never the token; the new value is read from the token file.
//
// Control-plane, so it takes no idempotency key: calling it twice rotates
// twice, which satisfies rotation's contract twice over. An operator who
// cannot tell whether a rotation landed is meant to be able to repeat it.
func (c *Client) RotateToken(ctx context.Context) (httpapi.TokenRotationView, error) {
	var out httpapi.TokenRotationView
	_, err := c.postControl(ctx, "/v1/daemon/rotate-token", nil, &out)
	return out, err
}

// CreateChannel registers a channel and reports whether the result was
// replayed from an earlier identical request.
func (c *Client) CreateChannel(ctx context.Context, body httpapi.CreateChannelBody, key model.IdempotencyKey) (httpapi.ChannelView, bool, error) {
	var out httpapi.ChannelView
	resp, err := c.post(ctx, "/v1/channels", key, body, &out)
	if err != nil {
		return httpapi.ChannelView{}, false, err
	}
	return out, resp.Header.Get("Idempotency-Replayed") == "true", nil
}

// ListChannels returns every registered channel.
func (c *Client) ListChannels(ctx context.Context) ([]httpapi.ChannelView, error) {
	var out []httpapi.ChannelView
	_, err := c.get(ctx, "/v1/channels", nil, &out)
	return out, err
}

// Channel resolves a channel by ID or name.
func (c *Client) Channel(ctx context.Context, ref string) (httpapi.ChannelView, error) {
	var out httpapi.ChannelView
	_, err := c.get(ctx, "/v1/channels/"+url.PathEscape(ref), nil, &out)
	return out, err
}

// History returns a page of channel messages, oldest first.
func (c *Client) History(ctx context.Context, ref string, before int64, limit int) ([]httpapi.MessageView, *httpapi.PageInfo, error) {
	q := url.Values{}
	if before > 0 {
		q.Set("before", strconv.FormatInt(before, 10))
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	var out []httpapi.MessageView
	page, err := c.get(ctx, "/v1/channels/"+url.PathEscape(ref)+"/messages", q, &out)
	return out, page, err
}

// ListJobs returns a channel's jobs, optionally filtered by state.
func (c *Client) ListJobs(ctx context.Context, ref, state string) ([]httpapi.JobView, error) {
	q := url.Values{}
	if state != "" {
		q.Set("state", state)
	}
	var out []httpapi.JobView
	_, err := c.get(ctx, "/v1/channels/"+url.PathEscape(ref)+"/jobs", q, &out)
	return out, err
}

// Job returns one job by ID.
func (c *Client) Job(ctx context.Context, id string) (httpapi.JobView, error) {
	var out httpapi.JobView
	_, err := c.get(ctx, "/v1/jobs/"+url.PathEscape(id), nil, &out)
	return out, err
}

// ApproveJob moves a job awaiting approval into the queue.
func (c *Client) ApproveJob(ctx context.Context, id string, key model.IdempotencyKey) (httpapi.JobActionView, bool, error) {
	return c.jobAction(ctx, id, "approve", nil, key)
}

// RejectJob refuses a job awaiting approval.
func (c *Client) RejectJob(ctx context.Context, id string, key model.IdempotencyKey) (httpapi.JobActionView, bool, error) {
	return c.jobAction(ctx, id, "reject", nil, key)
}

// RetryJob re-queues a job that stopped without a usable result.
func (c *Client) RetryJob(ctx context.Context, id string, key model.IdempotencyKey) (httpapi.JobActionView, bool, error) {
	return c.jobAction(ctx, id, "retry", nil, key)
}

// CancelJob cancels a job, interrupting its turn if one is in flight.
func (c *Client) CancelJob(ctx context.Context, id string, key model.IdempotencyKey) (httpapi.JobActionView, bool, error) {
	return c.jobAction(ctx, id, "cancel", nil, key)
}

// OverrideJob releases a policy-quarantined job with an audited reason.
func (c *Client) OverrideJob(ctx context.Context, id, reason string, key model.IdempotencyKey) (httpapi.JobActionView, bool, error) {
	return c.jobAction(ctx, id, "override", httpapi.OverrideBody{Reason: reason}, key)
}

// jobAction posts one lifecycle action and reports whether it replayed.
func (c *Client) jobAction(
	ctx context.Context, id, action string, body any, key model.IdempotencyKey,
) (httpapi.JobActionView, bool, error) {
	var out httpapi.JobActionView
	resp, err := c.post(ctx, "/v1/jobs/"+url.PathEscape(id)+"/"+action, key, body, &out)
	if err != nil {
		return httpapi.JobActionView{}, false, err
	}
	return out, resp.Header.Get("Idempotency-Replayed") == "true", nil
}

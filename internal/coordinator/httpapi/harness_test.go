package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/auth"
	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/paths"
	"github.com/Afterlife8191/veil-public/internal/coordinator/service"
	"github.com/Afterlife8191/veil-public/internal/coordinator/store"
)

// fixture is a running API server with a real store and owner token behind it.
//
// The store is real rather than a fake because the transport's job is to hand
// arguments to the service unchanged and encode what comes back; a fake would
// mostly test the fake. It is cheap: an empty SQLite database in a temp dir.
type fixture struct {
	t        *testing.T
	server   *Server
	http     *httptest.Server
	store    *store.Store
	svc      *service.Coordinator
	owner    *auth.Owner
	token    string
	stopped  chan struct{}
	stopOnce sync.Once
	// root is a stable project root, so a request repeated against this
	// fixture is byte-identical rather than merely similar.
	root string
	// instructionsDir is stable for the same reason.
	instructionsDir string
	// jobSeeds memoises seeded job pairs, so a repeated exerciser call is a
	// replay of one request rather than a new one against fresh jobs.
	jobSeeds map[jobSeed][2]string
}

func newFixture(t *testing.T, opts Options) *fixture {
	t.Helper()

	dir := t.TempDir()
	stateDir := filepath.Join(dir, "state")
	if err := paths.EnsureDir(stateDir); err != nil {
		t.Fatal(err)
	}

	st, err := store.OpenWith(context.Background(), store.Options{Path: filepath.Join(stateDir, "veil.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })

	owner, err := auth.Create(filepath.Join(stateDir, "owner.token"))
	if err != nil {
		t.Fatal(err)
	}

	f := &fixture{
		t: t, store: st, owner: owner, token: owner.Token().Reveal(),
		stopped: make(chan struct{}), root: t.TempDir(),
	}

	svc, err := service.New(service.Options{
		Store: st,
		Owner: owner,
		Paths: paths.Paths{StateDir: stateDir, Socket: filepath.Join(dir, "veil.sock"), LogDir: stateDir},
		// Once, like the real coordinator's requestStop. `stop` is repeat-safe
		// precisely because shutdown happens once per process, so a fixture
		// that panicked on the second call would model the opposite.
		Stop: func() { f.stopOnce.Do(func() { close(f.stopped) }) },
	})
	if err != nil {
		t.Fatal(err)
	}
	f.svc = svc

	opts.Service = svc
	srv, err := New(opts)
	if err != nil {
		t.Fatal(err)
	}
	f.server = srv
	f.http = httptest.NewServer(srv)
	t.Cleanup(f.http.Close)
	return f
}

// request builds a request against the fixture. An empty token omits the
// Authorization header entirely.
func (f *fixture) request(method, path, token string, body any) *http.Request {
	f.t.Helper()
	var payload io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			f.t.Fatal(err)
		}
		payload = bytes.NewReader(encoded)
	}
	req, err := http.NewRequest(method, f.http.URL+path, payload)
	if err != nil {
		f.t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return req
}

// do sends a request and returns the response with its body already read.
func (f *fixture) do(req *http.Request) (*http.Response, []byte) {
	f.t.Helper()
	resp, err := f.http.Client().Do(req)
	if err != nil {
		f.t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		f.t.Fatal(err)
	}
	return resp, body
}

// owner sends an authenticated request, adding an idempotency key for
// mutations so the caller can test the operation rather than the middleware.
func (f *fixture) ownerCall(method, path string, body any, key string) (*http.Response, []byte) {
	f.t.Helper()
	req := f.request(method, path, f.token, body)
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	return f.do(req)
}

// rawKeyCall sends an authenticated request with the Idempotency-Key fields
// set verbatim — including an empty one, or several.
//
// ownerCall normalises the header away when the key is empty and can only set
// one, which is exactly the blind spot an earlier review exploited: the suite
// could not express the request that bypassed the rejection.
func (f *fixture) rawKeyCall(method, path string, body any, keys []string) (*http.Response, []byte) {
	f.t.Helper()
	req := f.request(method, path, f.token, body)
	for _, k := range keys {
		req.Header.Add(idempotencyHeader, k)
	}
	return f.do(req)
}

// decodeData unmarshals the data member of a success envelope.
func (f *fixture) decodeData(body []byte, dst any) {
	f.t.Helper()
	var envelope struct {
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		f.t.Fatalf("response is not a success envelope: %v (%s)", err, body)
	}
	if err := json.Unmarshal(envelope.Data, dst); err != nil {
		f.t.Fatalf("decode data: %v (%s)", err, body)
	}
}

// decodeError unmarshals an error envelope.
func (f *fixture) decodeError(body []byte) APIError {
	f.t.Helper()
	var envelope errorBody
	if err := json.Unmarshal(body, &envelope); err != nil {
		f.t.Fatalf("response is not an error envelope: %v (%s)", err, body)
	}
	return envelope.Error
}

// createChannel registers a channel through the API and returns it.
func (f *fixture) createChannel(name string) ChannelView {
	f.t.Helper()
	resp, body := f.ownerCall(http.MethodPost, "/v1/channels",
		CreateChannelBody{Name: name, Root: f.t.TempDir()}, "create-"+name)
	if resp.StatusCode != http.StatusOK {
		f.t.Fatalf("create channel %s: status %d (%s)", name, resp.StatusCode, body)
	}
	var ch ChannelView
	f.decodeData(body, &ch)
	return ch
}

// appendMessage writes a message straight to the store and wakes watchers.
//
// The daemon layer ships no message-write endpoint on purpose (see the scope note in package
// service), so the event stream is driven the way the domain layer's `say` will drive it:
// commit, then notify. Doing it through the store keeps that ordering honest
// rather than inventing a test-only publish path that skips the database.
func (f *fixture) appendMessage(channelID, body string) model.Message {
	f.t.Helper()
	m := f.appendMessageWithoutNotify(channelID, body)
	f.svc.Notify(m.ChannelID)
	return m
}

// appendMessageWithoutNotify commits a message and deliberately skips the
// wake-up, standing in for a writer that forgets to publish.
func (f *fixture) appendMessageWithoutNotify(channelID, body string) model.Message {
	f.t.Helper()
	id, err := model.ParseID(channelID)
	if err != nil {
		f.t.Fatal(err)
	}
	out, _, err := f.store.AppendMessage(context.Background(), store.AppendMessageRequest{
		ChannelID:  id,
		Kind:       model.MessageChat,
		AuthorType: model.AuthorHuman,
		Body:       body,
	})
	if err != nil {
		f.t.Fatal(err)
	}
	return out.Message
}

// waitFor polls cond until it holds or the deadline passes.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// bodyOf wraps a literal request body.
func bodyOf(s string) io.ReadCloser { return io.NopCloser(strings.NewReader(s)) }

// --- Domain seeding for the domain-layer route exercisers -------------------------

// seedChannel registers the channel the domain routes act on.
//
// It uses a fixed idempotency key, so calling it before every exerciser is a
// replay rather than a second registration — which matters because the design permits
// only one channel per root, and a seed that failed the second time would make
// the exercisers fail for a reason that is not the property under test.
func (f *fixture) seedChannel() {
	f.t.Helper()
	resp, body := f.ownerCall(http.MethodPost, "/v1/channels",
		CreateChannelBody{Name: "probe", Root: f.root}, "seed-channel")
	if resp.StatusCode != http.StatusOK {
		f.t.Fatalf("seed channel: %d (%s)", resp.StatusCode, body)
	}
}

// seedAgent registers the two bindings the mention and handoff routes need.
func (f *fixture) seedAgent() {
	f.t.Helper()
	f.seedChannel()
	for _, role := range []string{"builder", "reviewer"} {
		resp, body := f.ownerCall(http.MethodPost, "/v1/channels/probe/agents",
			AddAgentBody{Role: role, Provider: "claude"}, "seed-agent-"+role)
		if resp.StatusCode != http.StatusOK {
			f.t.Fatalf("seed agent %s: %d (%s)", role, resp.StatusCode, body)
		}
	}
}

// instructionsFile writes a role-instruction file and returns its path.
//
// The directory is fixed per fixture rather than a fresh t.TempDir() per call.
// A new directory each time would give the same logical request a different
// path, so a replay would look like a reuse — the test would fail for a reason
// that is entirely the test's own.
func (f *fixture) instructionsFile(name, content string) string {
	f.t.Helper()
	if f.instructionsDir == "" {
		f.instructionsDir = f.t.TempDir()
	}
	path := filepath.Join(f.instructionsDir, name)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		f.t.Fatal(err)
	}
	return path
}

// findingCount reports how many findings the probe channel holds.
//
// It reads them through the API rather than the store, because the property it
// serves — a replayed refusal records nothing further — is about what a client
// can observe.
func (f *fixture) findingCount() int {
	f.t.Helper()
	resp, body := f.ownerCall(http.MethodGet, "/v1/channels/probe/findings", nil, "")
	if resp.StatusCode != http.StatusOK {
		f.t.Fatalf("list findings: %d (%s)", resp.StatusCode, body)
	}
	var out []FindingView
	f.decodeData(body, &out)
	return len(out)
}

func strptr(s string) *string { return &s }

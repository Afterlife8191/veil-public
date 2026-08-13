package httpapi

import (
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"testing"
)

// TestAuthorizationMatrixIsExhaustive is acceptance scenario 22's API half and
// the plan's "exhaustive unauthenticated-local/owner authorization matrix
// and proof that no non-owner route exists".
//
// It enumerates the router's own table rather than a list written here, so a
// route added later is covered the day it is added. A route in a third class,
// or a data route left unauthenticated, fails this test rather than shipping.
func TestAuthorizationMatrixIsExhaustive(t *testing.T) {
	f := newFixture(t, Options{})
	ch := f.createChannel("project-a")

	// the design fixes the unauthenticated-local surface at exactly these two.
	publicRoutes := map[string]bool{"GET /v1/health": true, "GET /v1/version": true}

	seenPublic := map[string]bool{}
	for _, rt := range f.server.Routes() {
		name := rt.Method + " " + rt.Pattern
		path := strings.ReplaceAll(rt.Pattern, "{ref}", ch.ID)

		switch rt.Class {
		case ClassLocal:
			if !publicRoutes[name] {
				t.Errorf("%s is unauthenticated-local but is not one of the two endpoints the design permits", name)
				continue
			}
			seenPublic[name] = true
			resp, _ := f.do(f.request(rt.Method, path, "", nil))
			if resp.StatusCode != http.StatusOK {
				t.Errorf("%s without a token = %d, want 200", name, resp.StatusCode)
			}

		case ClassOwner:
			for _, tc := range []struct{ label, token string }{
				{"no token", ""},
				{"wrong token", strings.Repeat("z", 43)},
			} {
				req := f.request(rt.Method, path, tc.token, nil)
				// A mutating route must reject the missing token before it
				// ever reaches the idempotency check, so supply a valid key:
				// otherwise a 400 would mask an authorization hole.
				req.Header.Set("Idempotency-Key", "auth-matrix-probe")
				resp, body := f.do(req)
				if resp.StatusCode != http.StatusUnauthorized {
					t.Errorf("%s with %s = %d, want 401", name, tc.label, resp.StatusCode)
					continue
				}
				if got := f.decodeError(body).Code; got != CodeUnauthorized {
					t.Errorf("%s with %s: code %q, want %q", name, tc.label, got, CodeUnauthorized)
				}
				if resp.Header.Get("WWW-Authenticate") == "" {
					t.Errorf("%s with %s: no WWW-Authenticate header", name, tc.label)
				}
			}

		default:
			t.Errorf("%s has authorization class %q; the design permits only %q and %q",
				name, rt.Class, ClassLocal, ClassOwner)
		}
	}

	for name := range publicRoutes {
		if !seenPublic[name] {
			t.Errorf("%s is required to be unauthenticated-local but is not served in that class", name)
		}
	}
}

// TestUnauthenticatedEndpointsRevealNoProjectData is the other half of
// scenario 22: the two open endpoints must expose no project, channel,
// binding, job, path, or configuration data.
//
// The canaries are the real values of a registered channel, so this fails if
// health or version ever grows a field that carries one.
func TestUnauthenticatedEndpointsRevealNoProjectData(t *testing.T) {
	f := newFixture(t, Options{})
	ch := f.createChannel("project-a")

	canaries := map[string]string{
		"channel name": ch.Name,
		"channel root": ch.Root,
		"channel id":   ch.ID,
		"token":        f.token,
		"state dir":    f.store.Path(),
	}

	for _, path := range []string{"/v1/health", "/v1/version"} {
		resp, body := f.do(f.request(http.MethodGet, path, "", nil))
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s = %d, want 200", path, resp.StatusCode)
		}
		for label, canary := range canaries {
			if canary != "" && strings.Contains(string(body), canary) {
				t.Errorf("GET %s leaked the %s: %s", path, label, body)
			}
		}
	}
}

func TestBearerTokenParsing(t *testing.T) {
	f := newFixture(t, Options{})

	tests := []struct {
		name   string
		header string
		want   int
	}{
		{"correct", "Bearer " + f.token, http.StatusOK},
		{"lowercase scheme", "bearer " + f.token, http.StatusOK},
		{"no scheme", f.token, http.StatusUnauthorized},
		{"wrong scheme", "Basic " + f.token, http.StatusUnauthorized},
		{"empty credential", "Bearer ", http.StatusUnauthorized},
		{"truncated token", "Bearer " + f.token[:len(f.token)-1], http.StatusUnauthorized},
		{"token with suffix", "Bearer " + f.token + "x", http.StatusUnauthorized},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := f.request(http.MethodGet, "/v1/status", "", nil)
			req.Header.Set("Authorization", tt.header)
			resp, _ := f.do(req)
			if resp.StatusCode != tt.want {
				t.Fatalf("status = %d, want %d", resp.StatusCode, tt.want)
			}
		})
	}
}

// TestMultipleAuthorizationFieldsAreRefused pins the credential half of the daemon layer
// an earlier review's lesson.
//
// The idempotency middleware read only the first header field and could be
// made to ignore a key it had promised to refuse. `bearerToken` had the same
// read. It fails closed rather than open — a wrong or absent credential is a
// 401 either way — so it was never the same severity, but a request presenting
// two credentials has not said which one it is making, and answering it means
// choosing on its behalf. Every combination below is refused, including two
// copies of the correct token: the ambiguity is the problem, not the values.
func TestMultipleAuthorizationFieldsAreRefused(t *testing.T) {
	f := newFixture(t, Options{})
	valid := "Bearer " + f.token

	for _, tc := range []struct {
		name   string
		fields []string
	}{
		{"valid then junk", []string{valid, "Bearer " + strings.Repeat("z", 43)}},
		{"junk then valid", []string{"Bearer " + strings.Repeat("z", 43), valid}},
		{"empty then valid", []string{"", valid}},
		{"valid then empty", []string{valid, ""}},
		{"two identical valid fields", []string{valid, valid}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := f.request(http.MethodGet, "/v1/status", "", nil)
			for _, v := range tc.fields {
				req.Header.Add("Authorization", v)
			}
			resp, body := f.do(req)
			if resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401 (%s)", resp.StatusCode, body)
			}
			if got := f.decodeError(body).Code; got != CodeUnauthorized {
				t.Errorf("code = %q, want %q", got, CodeUnauthorized)
			}
		})
	}
}

// TestRotatedTokenStopsAuthenticating pairs with the auth package's rotation
// test at the transport layer: after rotation the old bearer token is refused
// and the new one works, with no restart in between.
func TestRotatedTokenStopsAuthenticating(t *testing.T) {
	f := newFixture(t, Options{})
	old := f.token

	resp, body := f.ownerCall(http.MethodPost, "/v1/daemon/rotate-token", nil, "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("rotate = %d (%s)", resp.StatusCode, body)
	}
	var rotated TokenRotationView
	f.decodeData(body, &rotated)
	if rotated.Generation != 2 {
		t.Fatalf("generation = %d, want 2", rotated.Generation)
	}
	if strings.Contains(string(body), f.owner.Token().Reveal()) {
		t.Fatal("the rotation response disclosed the new token")
	}

	if resp, _ := f.do(f.request(http.MethodGet, "/v1/status", old, nil)); resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status with the superseded token = %d, want 401", resp.StatusCode)
	}
	fresh := f.owner.Token().Reveal()
	if resp, _ := f.do(f.request(http.MethodGet, "/v1/status", fresh, nil)); resp.StatusCode != http.StatusOK {
		t.Fatalf("status with the new token = %d, want 200", resp.StatusCode)
	}
}

// TestIdempotentCreateReturnsTheOriginalResult is acceptance scenario 18 at the
// API level: the retry returns the original result and creates nothing new.
func TestIdempotentCreateReturnsTheOriginalResult(t *testing.T) {
	f := newFixture(t, Options{})
	root := t.TempDir()
	body := CreateChannelBody{Name: "project-a", Root: root}

	first, firstBody := f.ownerCall(http.MethodPost, "/v1/channels", body, "key-1")
	if first.StatusCode != http.StatusOK {
		t.Fatalf("first create = %d (%s)", first.StatusCode, firstBody)
	}
	if first.Header.Get("Idempotency-Replayed") != "" {
		t.Fatal("the first call was marked as a replay")
	}

	second, secondBody := f.ownerCall(http.MethodPost, "/v1/channels", body, "key-1")
	if second.StatusCode != first.StatusCode {
		t.Fatalf("replay status = %d, want %d", second.StatusCode, first.StatusCode)
	}
	if string(secondBody) != string(firstBody) {
		t.Fatalf("replay body differs from the original:\n first: %s\nsecond: %s", firstBody, secondBody)
	}
	if second.Header.Get("Idempotency-Replayed") != "true" {
		t.Fatal("the replay was not marked as one")
	}

	var channels []ChannelView
	_, listBody := f.ownerCall(http.MethodGet, "/v1/channels", nil, "")
	f.decodeData(listBody, &channels)
	if len(channels) != 1 {
		t.Fatalf("channel count after a retried create = %d, want 1", len(channels))
	}
}

// TestIdempotencyKeyReusedForADifferentRequest proves the refusal reaches the
// client as a 409 with its own code.
//
// The detection itself is the store's: since migration 2 every replay record
// carries a digest of the request that produced it. The second case is the one
// that matters here — it differs only in a field the handler's old name
// comparison could not have seen, so it fails unless the general mechanism is
// the thing answering.
func TestIdempotencyKeyReusedForADifferentRequest(t *testing.T) {
	root := t.TempDir()
	cases := []struct {
		name    string
		variant CreateChannelBody
	}{
		{"a different channel", CreateChannelBody{Name: "project-b", Root: t.TempDir()}},
		{"the same channel with a different dispatch mode",
			CreateChannelBody{Name: "project-a", Root: root, DispatchMode: "auto"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, Options{})
			f.ownerCall(http.MethodPost, "/v1/channels",
				CreateChannelBody{Name: "project-a", Root: root}, "shared")

			resp, body := f.ownerCall(http.MethodPost, "/v1/channels", tc.variant, "shared")
			if resp.StatusCode != http.StatusConflict {
				t.Fatalf("status = %d, want 409 (%s)", resp.StatusCode, body)
			}
			if got := f.decodeError(body).Code; got != CodeIdempotencyReused {
				t.Fatalf("code = %q, want %q", got, CodeIdempotencyReused)
			}
		})
	}
}

func TestMutationsRequireAValidIdempotencyKey(t *testing.T) {
	f := newFixture(t, Options{})
	body := CreateChannelBody{Name: "project-a", Root: t.TempDir()}

	tests := []struct {
		name string
		key  string
		want string
	}{
		{"missing", "", CodeIdempotencyNeeded},
		{"leading dash", "-nope", CodeInvalidRequest},
		{"with space", "a key", CodeInvalidRequest},
		{"too long", strings.Repeat("k", 200), CodeInvalidRequest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := f.request(http.MethodPost, "/v1/channels", f.token, body)
			if tt.key != "" {
				req.Header.Set("Idempotency-Key", tt.key)
			}
			resp, respBody := f.do(req)
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400 (%s)", resp.StatusCode, respBody)
			}
			if got := f.decodeError(respBody).Code; got != tt.want {
				t.Fatalf("code = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestErrorEnvelopeIsStable checks that every failure a client can provoke
// arrives in one shape with a known code. A client branches on the code, so an
// endpoint answering in Go's default plain text would break it.
func TestErrorEnvelopeIsStable(t *testing.T) {
	f := newFixture(t, Options{})
	ch := f.createChannel("project-a")

	tests := []struct {
		name       string
		method     string
		path       string
		body       any
		key        string
		wantStatus int
		wantCode   string
	}{
		{"unknown endpoint", http.MethodGet, "/v1/nope", nil, "", http.StatusNotFound, CodeNotFound},
		{"unknown channel", http.MethodGet, "/v1/channels/absent", nil, "", http.StatusNotFound, CodeNotFound},
		{"wrong method", http.MethodDelete, "/v1/channels", nil, "", http.StatusMethodNotAllowed, CodeMethodNotAllowed},
		{"invalid channel name", http.MethodPost, "/v1/channels",
			CreateChannelBody{Name: "Not Valid", Root: "/tmp"}, "k1", http.StatusBadRequest, CodeInvalidRequest},
		{"missing root", http.MethodPost, "/v1/channels",
			CreateChannelBody{Name: "ok", Root: ""}, "k2", http.StatusBadRequest, CodeInvalidRequest},
		{"root does not exist", http.MethodPost, "/v1/channels",
			CreateChannelBody{Name: "ok", Root: "/nonexistent/path/xyz"}, "k3", http.StatusBadRequest, CodeInvalidRequest},
		{"duplicate channel name", http.MethodPost, "/v1/channels",
			CreateChannelBody{Name: ch.Name, Root: t.TempDir()}, "k4", http.StatusConflict, CodeConflict},
		{"bad job state filter", http.MethodGet, "/v1/channels/" + ch.ID + "/jobs?state=nope",
			nil, "", http.StatusBadRequest, CodeInvalidRequest},
		{"bad cursor", http.MethodGet, "/v1/channels/" + ch.ID + "/events?after=not-a-cursor",
			nil, "", http.StatusBadRequest, CodeInvalidRequest},
		{"negative limit", http.MethodGet, "/v1/channels/" + ch.ID + "/messages?limit=-1",
			nil, "", http.StatusBadRequest, CodeInvalidRequest},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp, body := f.ownerCall(tt.method, tt.path, tt.body, tt.key)
			if resp.StatusCode != tt.wantStatus {
				t.Fatalf("status = %d, want %d (%s)", resp.StatusCode, tt.wantStatus, body)
			}
			if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
				t.Fatalf("content type = %q, want JSON", ct)
			}
			apiErr := f.decodeError(body)
			if apiErr.Code != tt.wantCode {
				t.Fatalf("code = %q, want %q", apiErr.Code, tt.wantCode)
			}
			if apiErr.Message == "" {
				t.Fatal("error has no message")
			}
			// A success envelope and an error envelope are mutually exclusive.
			var both map[string]json.RawMessage
			if err := json.Unmarshal(body, &both); err != nil {
				t.Fatal(err)
			}
			if _, ok := both["data"]; ok {
				t.Fatalf("error response also carried data: %s", body)
			}
		})
	}
}

func TestRequestBodyValidation(t *testing.T) {
	f := newFixture(t, Options{MaxRequestBytes: 256})

	t.Run("unknown field", func(t *testing.T) {
		req := f.request(http.MethodPost, "/v1/channels", f.token, nil)
		req.Header.Set("Idempotency-Key", "k")
		req.Header.Set("Content-Type", "application/json")
		req.Body = bodyOf(`{"name":"a","root":"/tmp","dispatch_moed":"auto"}`)
		resp, body := f.do(req)
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400 (%s)", resp.StatusCode, body)
		}
	})

	t.Run("wrong content type", func(t *testing.T) {
		req := f.request(http.MethodPost, "/v1/channels", f.token, nil)
		req.Header.Set("Idempotency-Key", "k")
		req.Header.Set("Content-Type", "text/plain")
		req.Body = bodyOf(`{"name":"a","root":"/tmp"}`)
		resp, body := f.do(req)
		if resp.StatusCode != http.StatusUnsupportedMediaType {
			t.Fatalf("status = %d, want 415 (%s)", resp.StatusCode, body)
		}
	})

	t.Run("oversized body", func(t *testing.T) {
		req := f.request(http.MethodPost, "/v1/channels", f.token, nil)
		req.Header.Set("Idempotency-Key", "k")
		req.Header.Set("Content-Type", "application/json")
		req.Body = bodyOf(`{"name":"a","root":"` + strings.Repeat("x", 512) + `"}`)
		resp, body := f.do(req)
		if resp.StatusCode != http.StatusRequestEntityTooLarge {
			t.Fatalf("status = %d, want 413 (%s)", resp.StatusCode, body)
		}
		if got := f.decodeError(body).Code; got != CodePayloadTooLarge {
			t.Fatalf("code = %q, want %q", got, CodePayloadTooLarge)
		}
	})
}

func TestChannelResolvesByNameAndID(t *testing.T) {
	f := newFixture(t, Options{})
	created := f.createChannel("project-a")

	for _, ref := range []string{created.ID, created.Name} {
		_, body := f.ownerCall(http.MethodGet, "/v1/channels/"+ref, nil, "")
		var got ChannelView
		f.decodeData(body, &got)
		if got.ID != created.ID {
			t.Fatalf("GET /v1/channels/%s returned id %s, want %s", ref, got.ID, created.ID)
		}
	}
}

// TestCanonicalRootCollision covers the design's one-channel-per-root rule against
// the spellings that make it interesting: a symlink and a trailing slash both
// name the same directory and must not register twice.
func TestCanonicalRootCollision(t *testing.T) {
	f := newFixture(t, Options{})
	root := t.TempDir()
	link := t.TempDir() + "/alias"
	if err := os.Symlink(root, link); err != nil {
		t.Fatal(err)
	}

	f.ownerCall(http.MethodPost, "/v1/channels", CreateChannelBody{Name: "first", Root: root}, "k1")

	for _, tc := range []struct{ name, spelling string }{
		{"symlink", link},
		{"trailing-slash", root + "/"},
		{"dot-segment", root + "/."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp, body := f.ownerCall(http.MethodPost, "/v1/channels",
				CreateChannelBody{Name: "second-" + tc.name, Root: tc.spelling}, "k-"+tc.name)
			if resp.StatusCode != http.StatusConflict {
				t.Fatalf("registering the same root as a %s = %d, want 409 (%s)", tc.name, resp.StatusCode, body)
			}
		})
	}
}

func TestStopIsRequestedOnce(t *testing.T) {
	f := newFixture(t, Options{})
	resp, body := f.ownerCall(http.MethodPost, "/v1/daemon/stop", nil, "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("stop = %d (%s)", resp.StatusCode, body)
	}
	var view StopView
	f.decodeData(body, &view)
	if !view.Stopping {
		t.Fatal("stop did not report that it is stopping")
	}
	select {
	case <-f.stopped:
	default:
		t.Fatal("the stop hook was not called")
	}
}

// TestRoutesRejectUnclassifiedEntries proves the router's own guard: a route
// with no authorization class is refused at construction rather than served.
func TestRoutesRejectUnclassifiedEntries(t *testing.T) {
	f := newFixture(t, Options{})

	s := &Server{svc: f.svc, log: f.server.log, opts: f.server.opts}
	s.routes = []Route{{Method: "GET", Pattern: "/v1/oops", Replay: ReplayNone, handler: s.handleHealth}}
	if err := s.install(); err == nil {
		t.Fatal("a route with no authorization class was installed")
	}

	// The replay class is refused on the same terms as the authorization
	// class: a route that declares neither must not become a route that
	// quietly accepts an Idempotency-Key it will not honour.
	s.routes = []Route{{Method: "GET", Pattern: "/v1/oops", Class: ClassOwner, handler: s.handleHealth}}
	if err := s.install(); err == nil {
		t.Fatal("a route with no replay class was installed")
	}

	for _, bad := range []Route{
		{Method: "POST", Pattern: "/v1/oops", Class: ClassLocal, Replay: ReplayDurable, handler: s.handleHealth},
		{Method: "POST", Pattern: "/v1/oops", Class: ClassLocal, Replay: ReplayControl, handler: s.handleHealth},
		{Method: "GET", Pattern: "/v1/oops", Class: ClassLocal, Replay: ReplayNone, Stream: true, handler: s.handleHealth},
		{Method: "POST", Pattern: "/v1/oops", Class: ClassOwner, Replay: ReplayControl, Stream: true, handler: s.handleHealth},
	} {
		s.routes = []Route{bad}
		if err := s.install(); err == nil {
			t.Fatalf("an invalid route was installed: %+v", bad)
		}
	}
}

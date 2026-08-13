package httpapi

import (
	"bytes"
	"net/http"
	"strings"
	"testing"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// exerciser drives one route so its replay class can be asserted against the
// live server rather than against a description of it.
//
// call performs the route once. A durable-replay route's call must be
// repeatable with the same key and must be the *same* request each time, since
// that is exactly what replay means.
type exerciser struct {
	// want is the replay class this walk expects the route to declare.
	//
	// The walk asserts it against Route.Replay rather than reading the class
	// off the route and testing whatever it finds. Branching on the route's own
	// declaration would make a misclassified route — a SQLite mutation labelled
	// `none`, say — prove its wrong label instead of failing.
	want Replay
	// call sends the route. key is empty for control-plane and read routes,
	// which reject the header.
	call func(f *fixture, key string) (*http.Response, []byte)
	// callVariant sends a *different* request to the same route, so the walk
	// can prove a key presented with different arguments is refused rather than
	// answered with the first request's result. Required on durable-replay
	// routes; the difference should be one the route would otherwise happily
	// accept, or the refusal proves nothing about the digest.
	callVariant func(f *fixture, key string) (*http.Response, []byte)
	// callRaw sends the route with header fields set verbatim, so the walk can
	// present an empty, duplicated, or mixed Idempotency-Key that the ordinary
	// helper would normalise away.
	callRaw func(f *fixture, keys []string) (*http.Response, []byte)
	// callRejected sends a request the pre-persistence gate refuses.
	//
	// A refusal is not a 2xx and still writes: it records a redacted finding.
	// That makes it one of the outcomes a durable-replay route promises to
	// replay, and an earlier review is what happens when it is not — the retry ran
	// the gate again and recorded the refusal a second time. Set on the routes
	// that carry gated content; nil elsewhere.
	callRejected func(f *fixture, key string) (*http.Response, []byte)
	// callRejectedVariant sends a *different* request that is also refused, and
	// whose redacted findings are indistinguishable from callRejected's.
	//
	// It is the reuse half of the refused path. an earlier review: the rejection
	// record was identified by what survived redaction, and two credentials of
	// one format redact identically, so this request replayed the other one's
	// refusal instead of reporting the key as spent. Required whenever
	// callRejected is set.
	callRejectedVariant func(f *fixture, key string) (*http.Response, []byte)
	// repeat, on a control-plane route, asserts the documented outcome of
	// calling it twice. Every control-plane route must state one.
	repeat func(t *testing.T, f *fixture)
}

// exercisers is the conformance walk's coverage map, keyed by "METHOD pattern".
//
// A route in the table with no entry here fails the walk. That is the
// mechanism behind the design's "a route cannot be added without appearing in that
// test": the test enumerates Server.Routes(), so the day a route is added is
// the day this map must grow.
func exercisers() map[string]exerciser {
	return map[string]exerciser{
		"GET /v1/health":  reads("/v1/health"),
		"GET /v1/version": reads("/v1/version"),
		"GET /v1/status":  reads("/v1/status"),

		"GET /v1/daemon/logs": reads("/v1/daemon/logs"),

		"POST /v1/daemon/stop": {
			want:    ReplayControl,
			callRaw: postRaw("/v1/daemon/stop", nil),
			call: func(f *fixture, key string) (*http.Response, []byte) {
				return f.ownerCall(http.MethodPost, "/v1/daemon/stop", nil, key)
			},
			// Documented repeat (the design, as narrowed on 2026-08-02): shutdown is
			// requested once per process and *concurrent* repeats share the
			// acknowledgement. This fixture's server keeps serving, which is
			// exactly the concurrent window — so it is the right evidence for
			// this half of the clause, and the wrong evidence for the other
			// half. What happens once shutdown begins and the listener closes
			// is not observable here at all; daemon's
			// TestRepeatedStopAgainstTheRealDaemon owns it. an earlier review
			// was this distinction going unstated.
			repeat: func(t *testing.T, f *fixture) {
				first, firstBody := f.ownerCall(http.MethodPost, "/v1/daemon/stop", nil, "")
				second, secondBody := f.ownerCall(http.MethodPost, "/v1/daemon/stop", nil, "")
				if first.StatusCode != http.StatusOK || second.StatusCode != http.StatusOK {
					t.Fatalf("stop statuses = %d then %d, want 200 twice", first.StatusCode, second.StatusCode)
				}
				if !bytes.Equal(firstBody, secondBody) {
					t.Errorf("a repeated stop answered differently:\n%s\n%s", firstBody, secondBody)
				}
				select {
				case <-f.stopped:
				default:
					t.Error("stop did not request shutdown")
				}
			},
		},

		"POST /v1/daemon/rotate-token": {
			want:    ReplayControl,
			callRaw: postRaw("/v1/daemon/rotate-token", nil),
			call: func(f *fixture, key string) (*http.Response, []byte) {
				return f.ownerCall(http.MethodPost, "/v1/daemon/rotate-token", nil, key)
			},
			// Documented repeat: it rotates again. This is the behaviour B1
			// reported as a defect; the ruling defines it as the contract, so
			// it is asserted rather than prevented. The cost is asserted too —
			// the token read between the two rotations stops working.
			repeat: func(t *testing.T, f *fixture) {
				before := f.owner.Token().Reveal()

				first, _ := f.ownerCall(http.MethodPost, "/v1/daemon/rotate-token", nil, "")
				middle := f.owner.Token().Reveal()
				// The caller must re-read the token to make the second call at
				// all. That is the repeat's advertised cost, not an
				// inconvenience of the test: the first rotation invalidated the
				// credential this client was holding.
				f.token = middle
				second, _ := f.ownerCall(http.MethodPost, "/v1/daemon/rotate-token", nil, "")
				after := f.owner.Token().Reveal()

				if first.StatusCode != http.StatusOK || second.StatusCode != http.StatusOK {
					t.Fatalf("rotate statuses = %d then %d, want 200 twice", first.StatusCode, second.StatusCode)
				}
				if middle == before || after == middle {
					t.Fatal("a repeated rotation did not rotate twice")
				}
				// The advertised cost of the repeat: every earlier value is dead.
				for name, dead := range map[string]string{"original": before, "intermediate": middle} {
					if _, ok := f.owner.Verify(dead); ok {
						t.Errorf("the %s token still authenticates after two rotations", name)
					}
				}
			},
		},

		"GET /v1/channels": reads("/v1/channels"),
		"POST /v1/channels": {
			want: ReplayDurable,
			call: func(f *fixture, key string) (*http.Response, []byte) {
				// One fixed request, so a repeat with the same key is a genuine
				// retry rather than a different call that happens to reuse it.
				return f.ownerCall(http.MethodPost, "/v1/channels",
					CreateChannelBody{Name: "conformance", Root: f.root}, key)
			},
			// A different channel under the same key. Both fields differ so the
			// request is one the route would have accepted on its own.
			callVariant: func(f *fixture, key string) (*http.Response, []byte) {
				return f.ownerCall(http.MethodPost, "/v1/channels",
					CreateChannelBody{Name: "different", Root: f.t.TempDir()}, key)
			},
			callRaw: func(f *fixture, keys []string) (*http.Response, []byte) {
				return f.rawKeyCall(http.MethodPost, "/v1/channels",
					CreateChannelBody{Name: "conformance", Root: f.root}, keys)
			},
		},
		"GET /v1/channels/{ref}":               reads("/v1/channels/probe"),
		"GET /v1/channels/{ref}/messages":      reads("/v1/channels/probe/messages"),
		"GET /v1/channels/{ref}/jobs":          reads("/v1/channels/probe/jobs"),
		"GET /v1/channels/{ref}/events":        reads("/v1/channels/probe/events?after="),
		"GET /v1/channels/{ref}/findings":      reads("/v1/channels/probe/findings"),
		"GET /v1/channels/{ref}/agents":        reads("/v1/channels/probe/agents"),
		"GET /v1/channels/{ref}/agents/{role}": reads("/v1/channels/probe/agents/builder"),
		"GET /v1/channels/{ref}/handoffs":      reads("/v1/channels/probe/handoffs"),

		"POST /v1/channels/{ref}/messages": withRejection(
			domainPost("/v1/channels/probe/messages",
				SayBody{Body: "a conformance message"},
				SayBody{Body: "a different message"}, seedChannel),
			func(f *fixture, key string) (*http.Response, []byte) {
				f.seedChannel()
				return f.ownerCall(http.MethodPost, "/v1/channels/probe/messages",
					SayBody{Body: "rotate this: " + gateFixture}, key)
			},
			func(f *fixture, key string) (*http.Response, []byte) {
				f.seedChannel()
				return f.ownerCall(http.MethodPost, "/v1/channels/probe/messages",
					SayBody{Body: "rotate this: " + gateFixtureVariant}, key)
			}),
		"POST /v1/channels/{ref}/dispatch-mode": domainPost("/v1/channels/probe/dispatch-mode",
			DispatchModeBody{Mode: "manual"},
			DispatchModeBody{Mode: "auto"}, seedChannel),
		"POST /v1/channels/{ref}/lifecycle": domainPost("/v1/channels/probe/lifecycle",
			LifecycleBody{Lifecycle: "paused"},
			LifecycleBody{Lifecycle: "active"}, seedChannel),
		"POST /v1/channels/{ref}/agents": withRejection(
			domainPost("/v1/channels/probe/agents",
				AddAgentBody{Role: "planner", Provider: "claude"},
				AddAgentBody{Role: "archivist", Provider: "codex"}, seedChannel),
			func(f *fixture, key string) (*http.Response, []byte) {
				f.seedChannel()
				return f.ownerCall(http.MethodPost, "/v1/channels/probe/agents", AddAgentBody{
					Role: "reporter", Provider: "claude",
					InstructionsFile: f.instructionsFile("leaky.md", "use "+gateFixture),
				}, key)
			},
			func(f *fixture, key string) (*http.Response, []byte) {
				f.seedChannel()
				return f.ownerCall(http.MethodPost, "/v1/channels/probe/agents", AddAgentBody{
					Role: "reporter", Provider: "claude",
					InstructionsFile: f.instructionsFile("leaky-variant.md", "use "+gateFixtureVariant),
				}, key)
			}),
		"POST /v1/channels/{ref}/agents/{role}/config": domainPost(
			"/v1/channels/probe/agents/builder/config",
			SetAgentConfigBody{Model: strptr("opus")},
			SetAgentConfigBody{Model: strptr("sonnet")}, seedAgent),
		"POST /v1/channels/{ref}/agents/{role}/enabled": domainPost(
			"/v1/channels/probe/agents/builder/enabled",
			SetEnabledBody{Enabled: false},
			SetEnabledBody{Enabled: true}, seedAgent),
		"POST /v1/channels/{ref}/handoffs": domainPost("/v1/channels/probe/handoffs",
			SetHandoffBody{From: "builder", To: "reviewer", Allow: true},
			SetHandoffBody{From: "reviewer", To: "builder", Allow: true}, seedAgent),

		// Instructions carry a file path, so the body cannot be a literal: the
		// file has to exist for the call to succeed, and the variant has to
		// name a different one to be a different request.
		"POST /v1/channels/{ref}/agents/{role}/instructions": {
			want: ReplayDurable,
			call: func(f *fixture, key string) (*http.Response, []byte) {
				f.seedAgent()
				return f.ownerCall(http.MethodPost, "/v1/channels/probe/agents/builder/instructions",
					SetInstructionsBody{File: f.instructionsFile("role.md", "be careful"), ResetSession: true}, key)
			},
			callVariant: func(f *fixture, key string) (*http.Response, []byte) {
				f.seedAgent()
				return f.ownerCall(http.MethodPost, "/v1/channels/probe/agents/builder/instructions",
					SetInstructionsBody{File: f.instructionsFile("other.md", "be different"), ResetSession: true}, key)
			},
			callRaw: func(f *fixture, keys []string) (*http.Response, []byte) {
				return f.rawKeyCall(http.MethodPost, "/v1/channels/probe/agents/builder/instructions",
					SetInstructionsBody{File: "/nonexistent", ResetSession: true}, keys)
			},
			callRejected: func(f *fixture, key string) (*http.Response, []byte) {
				f.seedAgent()
				return f.ownerCall(http.MethodPost, "/v1/channels/probe/agents/builder/instructions",
					SetInstructionsBody{
						File:         f.instructionsFile("leaky.md", "use "+gateFixture),
						ResetSession: true,
					}, key)
			},
			callRejectedVariant: func(f *fixture, key string) (*http.Response, []byte) {
				f.seedAgent()
				return f.ownerCall(http.MethodPost, "/v1/channels/probe/agents/builder/instructions",
					SetInstructionsBody{
						File:         f.instructionsFile("leaky-variant.md", "use "+gateFixtureVariant),
						ResetSession: true,
					}, key)
			},
		},

		"GET /v1/jobs/{id}": {
			want: ReplayNone,
			call: func(f *fixture, key string) (*http.Response, []byte) {
				id, _ := f.seedJobPair(seedQueued)
				return f.ownerCall(http.MethodGet, "/v1/jobs/"+id, nil, key)
			},
			callRaw: func(f *fixture, keys []string) (*http.Response, []byte) {
				return f.rawKeyCall(http.MethodGet, "/v1/jobs/"+model.NewID().String(), nil, keys)
			},
		},
		"POST /v1/jobs/{id}/approve":  jobAction("approve", seedAwaiting, noBody),
		"POST /v1/jobs/{id}/reject":   jobAction("reject", seedAwaiting, noBody),
		"POST /v1/jobs/{id}/retry":    jobAction("retry", seedRetryable, noBody),
		"POST /v1/jobs/{id}/cancel":   jobAction("cancel", seedQueued, noBody),
		"POST /v1/jobs/{id}/override": jobAction("override", seedQuarantined, overrideBody),
	}
}

// seed prepares the domain state a route's call needs.
type seed func(*fixture)

func seedChannel(f *fixture) { f.seedChannel() }
func seedAgent(f *fixture)   { f.seedAgent() }

// domainPost builds the exerciser for a durable-replay POST whose request and
// differing variant are both plain JSON bodies.
//
// The variant must be a request the route would otherwise accept: a refusal
// that the route would have produced anyway proves nothing about the key.
func domainPost(path string, body, variant any, prepare seed) exerciser {
	return exerciser{
		want: ReplayDurable,
		call: func(f *fixture, key string) (*http.Response, []byte) {
			prepare(f)
			return f.ownerCall(http.MethodPost, path, body, key)
		},
		callVariant: func(f *fixture, key string) (*http.Response, []byte) {
			prepare(f)
			return f.ownerCall(http.MethodPost, path, variant, key)
		},
		callRaw: func(f *fixture, keys []string) (*http.Response, []byte) {
			return f.rawKeyCall(http.MethodPost, path, body, keys)
		},
	}
}

// gateFixture is a synthetic credential in a reviewed high-confidence format,
// so a request carrying it is refused by the pre-persistence gate.
const gateFixture = "AKIAIOSFODNN7EXAMPLE"

// gateFixtureVariant is a different credential of the same format. It redacts
// to the same `AKIA…LE`, so only the request identity can tell the two apart.
const gateFixtureVariant = "AKIAXXXXXXXXXXXXXXLE"

// withRejection attaches the refused-request calls to an exerciser.
func withRejection(ex exerciser, call, variant func(*fixture, string) (*http.Response, []byte)) exerciser {
	ex.callRejected, ex.callRejectedVariant = call, variant
	return ex
}

// reads builds the exerciser for a route that neither mutates nor replays.
func reads(path string) exerciser {
	return exerciser{
		want: ReplayNone,
		call: func(f *fixture, key string) (*http.Response, []byte) {
			return f.ownerCall(http.MethodGet, path, nil, key)
		},
		callRaw: func(f *fixture, keys []string) (*http.Response, []byte) {
			return f.rawKeyCall(http.MethodGet, path, nil, keys)
		},
	}
}

func postRaw(path string, body any) func(*fixture, []string) (*http.Response, []byte) {
	return func(f *fixture, keys []string) (*http.Response, []byte) {
		return f.rawKeyCall(http.MethodPost, path, body, keys)
	}
}

// TestReplayClassConformance is the design's route-table walk and the daemon layer's exit-gate
// evidence for acceptance scenario 18.
//
// It enumerates the served table rather than a list written beside it, so the
// properties below hold for every route that exists — including one added
// after this test was written, which fails for want of an exerciser.
func TestReplayClassConformance(t *testing.T) {
	server := newFixture(t, Options{}).server
	known := exercisers()

	for _, rt := range server.Routes() {
		name := rt.Method + " " + rt.Pattern
		t.Run(name, func(t *testing.T) {
			// Every route declares both classes. install() already refuses a
			// route without them; asserting here names the omission.
			if rt.Class == "" {
				t.Fatal("route declares no authorization class")
			}
			if rt.Replay == "" {
				t.Fatal("route declares no replay class")
			}
			ex, ok := known[name]
			if !ok {
				t.Fatalf("route has no exerciser in this walk: add one to exercisers() "+
					"so its %s contract is proven, not assumed", rt.Replay)
			}
			// The walk's own expectation, compared against the declaration
			// rather than taken from it. Without this, a route whose class was
			// changed by mistake would quietly be tested as the thing it was
			// mislabelled, and pass.
			if ex.want != rt.Replay {
				t.Fatalf("route declares replay class %q; this walk expects %q. "+
					"If the change is intended, update exercisers() deliberately.", rt.Replay, ex.want)
			}
			if ex.callRaw == nil {
				t.Fatal("exerciser cannot send raw Idempotency-Key fields; " +
					"the duplicate-header cases cannot be proven for this route")
			}
			if rt.Replay == ReplayDurable && ex.callVariant == nil {
				t.Fatal("a durable-replay route must supply callVariant; without a " +
					"differing request the reuse refusal cannot be proven")
			}
			assertHeaderMultiplicity(t, rt, ex)

			switch rt.Replay {
			case ReplayDurable:
				assertDurableReplay(t, rt, ex)
				if ex.callRejected != nil {
					if ex.callRejectedVariant == nil {
						t.Fatal("a route with a refused-request case must supply " +
							"callRejectedVariant; without a differing refusal the " +
							"rejection's request identity cannot be proven")
					}
					t.Run("a refused request replays too", func(t *testing.T) {
						assertRejectionReplays(t, ex)
					})
				}
			case ReplayControl:
				assertKeyRejected(t, ex)
				if ex.repeat == nil {
					t.Fatal("a control-plane route must state what a repeat does; none asserted")
				}
				t.Run("documented repeat", func(t *testing.T) {
					ex.repeat(t, newFixture(t, Options{}))
				})
			case ReplayNone:
				assertKeyRejected(t, ex)
			default:
				t.Fatalf("unknown replay class %q", rt.Replay)
			}
		})
	}
}

// assertHeaderMultiplicity is an earlier review's regression net.
//
// The rejection is a test of *presence*, not of the first field's value. An
// empty first field followed by a valid one is the shape that bypassed it: the
// coordinator read "no key", ran the control mutation, and ignored a key it had
// promised to refuse. Every route is checked, because the middleware that made
// the mistake wraps every route.
func assertHeaderMultiplicity(t *testing.T, rt Route, ex exerciser) {
	t.Helper()

	cases := []struct {
		name string
		keys []string
	}{
		{"an empty field", []string{""}},
		{"an empty field then a valid one", []string{"", "smuggled-valid-key"}},
		{"a valid field then an empty one", []string{"smuggled-valid-key", ""}},
		{"two valid fields", []string{"key-one", "key-two"}},
		{"two identical fields", []string{"same-key", "same-key"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, Options{})
			before := f.owner.Token().Reveal()

			resp, body := ex.callRaw(f, tc.keys)
			if resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400 (%s)", resp.StatusCode, body)
			}
			// A refused request must not have done its work. On rotate-token
			// that is the whole finding: it returned 200 and advanced the
			// generation while ignoring the key.
			if rt.Mutates() {
				if f.owner.Token().Reveal() != before {
					t.Error("a refused request rotated the token anyway")
				}
				select {
				case <-f.stopped:
					t.Error("a refused request shut the coordinator down anyway")
				default:
				}
			}
		})
	}
}

// assertDurableReplay proves the same key returns the original result byte for
// byte and does no further work.
func assertDurableReplay(t *testing.T, rt Route, ex exerciser) {
	t.Helper()
	f := newFixture(t, Options{})

	t.Run("the key is required", func(t *testing.T) {
		resp, body := ex.call(f, "")
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("status without a key = %d, want 400 (%s)", resp.StatusCode, body)
		}
		if code := f.decodeError(body).Code; code != CodeIdempotencyNeeded {
			t.Errorf("code = %q, want %q", code, CodeIdempotencyNeeded)
		}
	})

	t.Run("the same key replays the original result", func(t *testing.T) {
		const key = "conformance-replay-key"
		first, firstBody := ex.call(f, key)
		if first.StatusCode != http.StatusOK {
			t.Fatalf("first call: status %d (%s)", first.StatusCode, firstBody)
		}
		if first.Header.Get("Idempotency-Replayed") != "" {
			t.Error("the first call announced itself as a replay")
		}

		second, secondBody := ex.call(f, key)
		if second.StatusCode != first.StatusCode {
			t.Fatalf("replay status = %d, want %d", second.StatusCode, first.StatusCode)
		}
		if !bytes.Equal(firstBody, secondBody) {
			t.Errorf("replay body differs from the original:\n%s\n%s", firstBody, secondBody)
		}
		if second.Header.Get("Idempotency-Replayed") != "true" {
			t.Error("the replay did not carry Idempotency-Replayed: true")
		}
	})

	// Reuse detection is the store's, applied to every keyed operation through
	// the recorded request digest, so the walk asserts it for
	// every durable route rather than for the one that used to compare its own
	// fields in the handler.
	t.Run("the key cannot be reused for a different request", func(t *testing.T) {
		// A fresh fixture: the subtest above already performed this route's
		// call, and a second one against the same fixture could fail on a
		// domain rule — one root may host only one channel — rather
		// than on the property under test.
		f := newFixture(t, Options{})
		const key = "conformance-reuse-key"
		if resp, body := ex.call(f, key); resp.StatusCode != http.StatusOK {
			t.Fatalf("seed call: status %d (%s)", resp.StatusCode, body)
		}
		resp, body := ex.callVariant(f, key)
		if resp.StatusCode != http.StatusConflict {
			t.Fatalf("status = %d, want 409 (%s)", resp.StatusCode, body)
		}
		if code := f.decodeError(body).Code; code != CodeIdempotencyReused {
			t.Errorf("code = %q, want %q", code, CodeIdempotencyReused)
		}
	})
}

// assertRejectionReplays proves the non-2xx, write-producing path keeps the
// same promise the success path does.
//
// The row count is the assertion that matters. A retry that answered 422 twice
// would look correct from the outside while having recorded the refusal a
// second time, which is exactly how an earlier review escaped a suite that was
// otherwise clean.
func assertRejectionReplays(t *testing.T, ex exerciser) {
	t.Helper()
	f := newFixture(t, Options{})
	const key = "conformance-rejected-key"

	first, firstBody := ex.callRejected(f, key)
	if first.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422 (%s)", first.StatusCode, firstBody)
	}
	if code := f.decodeError(firstBody).Code; code != CodeContentRejected {
		t.Fatalf("code = %q, want %q", code, CodeContentRejected)
	}
	if first.Header.Get("Idempotency-Replayed") != "" {
		t.Error("the first refusal announced itself as a replay")
	}
	after := f.findingCount()
	if after == 0 {
		t.Fatal("the refusal recorded no finding; this walk would prove nothing")
	}

	second, secondBody := ex.callRejected(f, key)
	if second.StatusCode != first.StatusCode {
		t.Fatalf("replayed status = %d, want %d (%s)", second.StatusCode, first.StatusCode, secondBody)
	}
	if !bytes.Equal(firstBody, secondBody) {
		t.Errorf("the replayed refusal differs from the original:\n%s\n%s", firstBody, secondBody)
	}
	if second.Header.Get("Idempotency-Replayed") != "true" {
		t.Error("the replayed refusal did not carry Idempotency-Replayed: true")
	}
	if got := f.findingCount(); got != after {
		t.Fatalf("findings = %d after the replay, want %d: the retry wrote again", got, after)
	}

	// A *different* refused request under the spent key. Its findings are
	// indistinguishable from the first's, so anything that identified the
	// rejection by what survives redaction answers it with the first refusal.
	variant, variantBody := ex.callRejectedVariant(f, key)
	if variant.StatusCode != http.StatusConflict {
		t.Fatalf("a different refused request = %d, want 409 (%s)", variant.StatusCode, variantBody)
	}
	if code := f.decodeError(variantBody).Code; code != CodeIdempotencyReused {
		t.Errorf("code = %q, want %q", code, CodeIdempotencyReused)
	}
	if variant.Header.Get("Idempotency-Replayed") != "" {
		t.Error("a refused reuse announced itself as a replay")
	}
	if got := f.findingCount(); got != after {
		t.Fatalf("findings = %d after the reuse, want %d: the refused request wrote anyway", got, after)
	}
}

// assertKeyRejected proves a route that does not replay refuses the header
// rather than accepting a promise it will not keep.
func assertKeyRejected(t *testing.T, ex exerciser) {
	t.Helper()
	f := newFixture(t, Options{})

	resp, body := ex.call(f, "some-client-key")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status with a key = %d, want 400 (%s)", resp.StatusCode, body)
	}
	apiErr := f.decodeError(body)
	if apiErr.Code != CodeInvalidRequest {
		t.Errorf("code = %q, want %q", apiErr.Code, CodeInvalidRequest)
	}
	if !strings.Contains(apiErr.Message, "Idempotency-Key") {
		t.Errorf("message does not name the offending header: %q", apiErr.Message)
	}
}

// TestControlRoutesRejectTheKeyBeforeActing is the ordering half of the
// rejection: a refused control call must not have performed its effect.
//
// Rejecting after acting would be worse than accepting the header, because the
// client would be told its request failed while the token had already rotated.
func TestControlRoutesRejectTheKeyBeforeActing(t *testing.T) {
	f := newFixture(t, Options{})
	before := f.owner.Token().Reveal()

	resp, body := f.ownerCall(http.MethodPost, "/v1/daemon/rotate-token", nil, "a-key")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 (%s)", resp.StatusCode, body)
	}
	if f.owner.Token().Reveal() != before {
		t.Fatal("a rejected rotation rotated the token anyway")
	}
	if f.owner.Generation() != 1 {
		t.Fatalf("generation = %d after a rejected rotation, want 1", f.owner.Generation())
	}

	resp, body = f.ownerCall(http.MethodPost, "/v1/daemon/stop", nil, "a-key")
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400 (%s)", resp.StatusCode, body)
	}
	select {
	case <-f.stopped:
		t.Fatal("a rejected stop shut the coordinator down anyway")
	default:
	}
}

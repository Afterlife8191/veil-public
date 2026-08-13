package httpapi

import (
	"context"
	"errors"
	"net/http"
	"runtime/debug"
	"strings"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// contextKey scopes this package's request-context values.
type contextKey int

const (
	ctxKeyGeneration contextKey = iota + 1
	ctxKeyIdempotency
)

// idempotencyHeader is the header the replay classes turn on. Every read of it
// goes through Header.Values, never Header.Get: a decision made on the first
// field alone ignores the rest of a request it has not fully read.
const idempotencyHeader = "Idempotency-Key"

// errInvalid reports a construction-time mistake in the route table.
func errInvalid(msg string) error { return errors.New("httpapi: " + msg) }

// requireOwner enforces the design's owner class.
//
// Authorization is a bearer token and nothing else: there is no cookie, no
// query parameter, and no peer-credential shortcut. A token in a URL ends up in
// shell history and logs, and a peer-credential check would authorize any
// process running as this user — which is precisely the accident the token
// exists to prevent.
func (s *Server) requireOwner(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		presented, ok := bearerToken(r)
		if !ok {
			s.denyOwner(w, "owner token required")
			return
		}
		generation, ok := s.svc.Owner().Verify(presented)
		if !ok {
			s.denyOwner(w, "owner token is not valid")
			return
		}
		// The generation travels with the request so a long-lived stream can
		// register under the token that authorized it and be closed when that
		// token is rotated.
		ctx := context.WithValue(r.Context(), ctxKeyGeneration, generation)
		next(w, r.WithContext(ctx))
	}
}

// denyOwner writes the 401. Both the missing and the invalid case use one code
// so a client branches on `unauthorized` alone; the message distinguishes them
// for a human, which reveals nothing an attacker does not already know about
// their own request.
func (s *Server) denyOwner(w http.ResponseWriter, message string) {
	w.Header().Set("WWW-Authenticate", `Bearer realm="veil"`)
	writeError(w, http.StatusUnauthorized, APIError{Code: CodeUnauthorized, Message: message})
}

// bearerToken extracts the credential from an Authorization header.
//
// More than one Authorization field is refused rather than resolved. an earlier review
// found the first-field-only read in the idempotency middleware; this is the
// same read on the credential path. It is not the same severity — picking the
// first field here fails closed, since a wrong or absent credential is a 401
// either way — but a request presenting two credentials has not said which one
// it is making, and answering it means choosing on its behalf.
func bearerToken(r *http.Request) (string, bool) {
	values := r.Header.Values("Authorization")
	if len(values) != 1 {
		return "", false
	}
	scheme, value, found := strings.Cut(values[0], " ")
	if !found || !strings.EqualFold(scheme, "Bearer") {
		return "", false
	}
	value = strings.TrimSpace(value)
	if value == "" {
		return "", false
	}
	return value, true
}

// generationFrom returns the token generation that authorized the request.
func generationFrom(ctx context.Context) uint64 {
	gen, _ := ctx.Value(ctxKeyGeneration).(uint64)
	return gen
}

// withIdempotencyKey requires and validates the Idempotency-Key header.
//
// the design makes the key mandatory on every durable-replay route rather than
// optional, so that a client retry after a timeout can never create a second
// message or start a second job. Requiring it at the edge means no handler can
// forget to thread one through, and no mutation can reach the store with an
// empty key that would silently skip the replay record.
func (s *Server) withIdempotencyKey(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// Header.Get would return only the first field, so a request carrying
		// two would have one of its keys silently ignored and the other
		// obeyed. Which one is a detail of Go's map ordering, not a contract,
		// and a request that names two different keys does not have a
		// well-defined retry identity at all. Refuse it.
		values := r.Header.Values(idempotencyHeader)
		if len(values) > 1 {
			badRequest(w, "exactly one Idempotency-Key header is allowed")
			return
		}
		raw := ""
		if len(values) == 1 {
			raw = values[0]
		}
		if raw == "" {
			writeError(w, http.StatusBadRequest, APIError{
				Code:    CodeIdempotencyNeeded,
				Message: "mutating requests require an Idempotency-Key header",
			})
			return
		}
		key, err := model.ParseIdempotencyKey(raw)
		if err != nil {
			badRequest(w, err.Error())
			return
		}
		next(w, r.WithContext(context.WithValue(r.Context(), ctxKeyIdempotency, key)))
	}
}

// rejectIdempotencyKey refuses the header on every route that is not
// durable-replay.
//
// Accepting a key the coordinator cannot honour is the defect an earlier review
// found: `rotate-token` required one, ignored it, and rotated twice on a
// retry. Silently ignoring it is how a client comes to build retry logic on a
// promise that was never kept, so the one rule that holds across the surface
// is that the header is honoured exactly where it is required and refused
// everywhere else.
// The test is presence, not value. Header.Get returns the first field only, so
// an empty first field followed by a real one read as "no key" and let the
// mutation run with a key the coordinator had just promised to refuse — B1's
// accept-and-ignore failure, rebuilt out of legal HTTP. A
// field that is present at all, with any value, in any position, is refused.
func (s *Server) rejectIdempotencyKey(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if len(r.Header.Values(idempotencyHeader)) > 0 {
			badRequest(w, "this endpoint does not replay: it must be called without an Idempotency-Key")
			return
		}
		next(w, r)
	}
}

// idempotencyKeyFrom returns the validated key for a durable-replay request.
func idempotencyKeyFrom(ctx context.Context) model.IdempotencyKey {
	key, _ := ctx.Value(ctxKeyIdempotency).(model.IdempotencyKey)
	return key
}

// markReplayed tells the client this response is a replay of an earlier
// identical request rather than fresh work.
//
// It is a header, not a body field, because the body must stay byte-identical
// to the original result: acceptance scenario 18 requires the retry to return
// the original result, and a body that announced its own replay would not be
// the original.
func markReplayed(w http.ResponseWriter) { w.Header().Set("Idempotency-Replayed", "true") }

// rejectReusedKey answers a key replayed against a different request.
//
// The detection is the store's, not this layer's: since migration 2 every
// replay record carries a digest of the request that produced it, so a key
// presented with different arguments is refused for every operation at once
// rather than by whichever fields a handler thought to compare. This function only renders that refusal.
func rejectReusedKey(w http.ResponseWriter, detail string) {
	writeError(w, http.StatusConflict, APIError{
		Code:    CodeIdempotencyReused,
		Message: "this Idempotency-Key was already used for a different request",
		Details: map[string]string{"mismatch": detail},
	})
}

// logPanic records a recovered handler panic and returns its correlation
// reference. The stack goes to the coordinator log, never to the client.
func (s *Server) logPanic(r *http.Request, v any) string {
	ref := model.NewID().String()
	s.log.Error("handler panicked",
		"ref", ref, "method", r.Method, "path", r.URL.Path,
		"panic", v, "stack", string(debug.Stack()))
	return ref
}

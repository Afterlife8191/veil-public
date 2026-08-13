package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/Afterlife8191/veil-public/internal/coordinator/auth"
	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/service"
	"github.com/Afterlife8191/veil-public/internal/coordinator/store"
)

// Error codes. They are part of the wire contract: a client branches on the
// code, never on the message, so a message may be reworded and a code may not.
const (
	CodeInvalidRequest    = "invalid_request"
	CodeUnauthorized      = "unauthorized"
	CodeNotFound          = "not_found"
	CodeConflict          = "conflict"
	CodeMethodNotAllowed  = "method_not_allowed"
	CodeIdempotencyNeeded = "idempotency_key_required"
	CodeIdempotencyReused = "idempotency_key_reused"
	CodeContentRejected   = "content_rejected"
	CodePayloadTooLarge   = "payload_too_large"
	CodeUnsupportedMedia  = "unsupported_media_type"
	CodeUnavailable       = "unavailable"
	CodeInternal          = "internal"
)

// successBody is the envelope for every successful response.
//
// The payload is nested under "data" rather than returned bare so that
// pagination, and anything a later version adds beside it, can appear without
// changing the shape of the resource itself.
type successBody struct {
	Data any       `json:"data"`
	Page *PageInfo `json:"page,omitempty"`
}

// PageInfo describes a page of a list response.
type PageInfo struct {
	// NextCursor is the opaque position to pass back for the following page.
	// Empty when there is nothing after this page.
	NextCursor string `json:"next_cursor,omitempty"`
	HasMore    bool   `json:"has_more"`
}

// errorBody is the envelope for every failed response. A response carries
// either data or error, never both.
type errorBody struct {
	Error APIError `json:"error"`
}

// APIError is the stable error shape.
type APIError struct {
	// Code is the machine-readable classification; branch on this.
	Code string `json:"code"`
	// Message is a human-readable explanation. It never carries a secret, a
	// token, a SQL statement, or an internal path.
	Message string `json:"message"`
	// Details carries structured context when there is any worth giving.
	Details map[string]string `json:"details,omitempty"`
}

func (e APIError) Error() string { return fmt.Sprintf("%s: %s", e.Code, e.Message) }

// writeJSON sends a success envelope.
func writeJSON(w http.ResponseWriter, status int, data any, page *PageInfo) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	// A failure here means the client hung up mid-write; the status line is
	// already committed, so there is nothing left to report to them.
	_ = json.NewEncoder(w).Encode(successBody{Data: data, Page: page})
}

// writeError sends an error envelope.
func writeError(w http.ResponseWriter, status int, err APIError) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(errorBody{Error: err})
}

// fail maps a service or store error to a status and a stable code.
//
// Anything not recognised is a 500 whose message is fixed. An unrecognised
// error can carry a SQL statement, a database path, or a filesystem layout,
// and a client is not entitled to any of them. The real error is logged with a
// correlation reference returned in the response, so a report of "internal
// error, ref abc" is still diagnosable from the coordinator log.
func fail(w http.ResponseWriter, log *slog.Logger, r *http.Request, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, APIError{Code: CodeNotFound, Message: err.Error()})
	case errors.Is(err, store.ErrKeyReused):
		// Its own code, not `conflict`: the request may be fine and the key is
		// what is spent, so the client's correct response is to mint a new key
		// rather than to change what it asked for.
		rejectReusedKey(w, err.Error())
	case errors.Is(err, store.ErrConflict),
		errors.Is(err, store.ErrNoCapacity),
		// An illegal lifecycle transition is a conflict with the record's
		// current state, not a malformed request and not an internal fault.
		// Acceptance scenario 24 depends on the distinction being visible: an
		// owner told "internal error" for a terminal limit quarantine cannot
		// tell that the refusal is the designed behaviour.
		errors.Is(err, model.ErrIllegalTransition),
		errors.Is(err, model.ErrNotInitialState):
		writeError(w, http.StatusConflict, APIError{Code: CodeConflict, Message: err.Error()})
	case errors.Is(err, service.ErrRejected):
		// 422, not 400: the request was well-formed and the *content* was
		// refused. It gets its own code because it is the one error a client
		// must never retry unchanged — the pre-persistence gate will refuse it
		// again, and the design makes the refused input unrecoverable either way.
		//
		// The message is the service's, which carries only the redacted
		// finding. Falling through to the internal-error branch would have been
		// worse than unhelpful: the operator would be told "internal error" for
		// the one refusal they most need to understand.
		writeError(w, http.StatusUnprocessableEntity, APIError{
			Code: CodeContentRejected, Message: err.Error()})
	case errors.Is(err, service.ErrInvalidArgument),
		errors.Is(err, model.ErrInvalidIdentifier),
		errors.Is(err, model.ErrInvalidID),
		errors.Is(err, model.ErrInvalidEnum),
		errors.Is(err, model.ErrInvalidRecord):
		writeError(w, http.StatusBadRequest, APIError{Code: CodeInvalidRequest, Message: err.Error()})
	case errors.Is(err, service.ErrUnavailable), errors.Is(err, auth.ErrNoToken):
		writeError(w, http.StatusServiceUnavailable, APIError{Code: CodeUnavailable, Message: err.Error()})
	default:
		ref := model.NewID().String()
		log.Error("request failed",
			"ref", ref, "method", r.Method, "path", r.URL.Path, "err", err)
		writeError(w, http.StatusInternalServerError, APIError{
			Code:    CodeInternal,
			Message: "internal error",
			Details: map[string]string{"ref": ref},
		})
	}
}

// badRequest is the shorthand for a caller mistake the service never sees.
func badRequest(w http.ResponseWriter, message string) {
	writeError(w, http.StatusBadRequest, APIError{Code: CodeInvalidRequest, Message: message})
}

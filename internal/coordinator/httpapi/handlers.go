package httpapi

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/service"
)

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, healthView(s.svc.Health()), nil)
}

func (s *Server) handleVersion(w http.ResponseWriter, r *http.Request) {
	v, err := s.svc.Version()
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	writeJSON(w, http.StatusOK, versionView(v), nil)
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	st, err := s.svc.Status(r.Context())
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	writeJSON(w, http.StatusOK, statusView(st), nil)
}

// handleStop requests shutdown and then acknowledges it.
//
// The order is the reverse of what it looks like it should be, and it is safe
// for a reason worth stating: http.Server.Shutdown closes the listener at once
// but waits for handlers that are already running, so this response completes
// even though the shutdown it announces has begun. Writing the response first
// would not be safer — it would only make the acknowledgement arrive before
// the coordinator had committed to anything.
func (s *Server) handleStop(w http.ResponseWriter, r *http.Request) {
	if err := s.svc.RequestStop(r.Context()); err != nil {
		fail(w, s.log, r, err)
		return
	}
	writeJSON(w, http.StatusOK, StopView{Stopping: true}, nil)
}

func (s *Server) handleLogs(w http.ResponseWriter, r *http.Request) {
	lines, err := intQuery(r.URL.Query().Get("lines"), 100)
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	out, err := s.svc.Logs(lines)
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	if out == nil {
		out = []string{}
	}
	writeJSON(w, http.StatusOK, LogsView{Lines: out}, nil)
}

// handleRotateToken performs the review's rotation.
//
// The response deliberately does not carry the new token. A rotation is an
// owner action performed from a terminal, and echoing the secret would put it
// in scrollback, in shell history if piped, and in any log an intermediary
// keeps — for the sake of saving one read of a file the owner already has
// permission to read.
func (s *Server) handleRotateToken(w http.ResponseWriter, r *http.Request) {
	out, err := s.svc.RotateToken(r.Context())
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	s.log.Info("owner token rotated", "generation", out.Generation)
	view := TokenRotationView{Generation: out.Generation, TokenPath: out.TokenPath}
	if out.DurabilityWarning != nil {
		// The rotation succeeded; only its durability is in doubt. It is logged
		// as well as returned because the next process to read this log may be
		// investigating a token that reverted after a crash.
		s.log.Warn("owner token rotation durability unconfirmed",
			"generation", out.Generation, "err", out.DurabilityWarning)
		view.DurabilityWarning = out.DurabilityWarning.Error()
	}
	writeJSON(w, http.StatusOK, view, nil)
}

func (s *Server) handleListChannels(w http.ResponseWriter, r *http.Request) {
	channels, err := s.svc.ListChannels(r.Context())
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	out := make([]ChannelView, 0, len(channels))
	for _, c := range channels {
		out = append(out, channelView(c))
	}
	writeJSON(w, http.StatusOK, out, nil)
}

// handleCreateChannel registers a channel.
//
// Success is 200, not 201, and the same 200 answers a replay. Acceptance
// scenario 18 requires a repeated request to return the original result, and a
// first call that answered 201 while the retry answered 200 would return a
// different result by definition. The Idempotency-Replayed header carries the
// distinction for anyone who needs it, without changing the result.
func (s *Server) handleCreateChannel(w http.ResponseWriter, r *http.Request) {
	var body CreateChannelBody
	if !decodeJSON(w, r, &body) {
		return
	}
	name, err := model.ParseName("channel name", body.Name)
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	mode := model.DispatchMode(body.DispatchMode)
	ch, replayed, err := s.svc.CreateChannel(r.Context(), service.CreateChannelRequest{
		Name:         name,
		Root:         body.Root,
		DispatchMode: mode,
		Key:          idempotencyKeyFrom(r.Context()),
	})
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	if replayed {
		// A replay here is a replay of *this* request: the store compares the
		// recorded request digest before returning a result, so a key reused
		// for a different channel never reaches this branch. That check used to
		// live here as a name comparison, which only covered the one field this
		// handler happened to know about.
		markReplayed(w)
	}
	writeJSON(w, http.StatusOK, channelView(ch), nil)
}

func (s *Server) handleGetChannel(w http.ResponseWriter, r *http.Request) {
	ch, err := s.svc.Channel(r.Context(), r.PathValue("ref"))
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	writeJSON(w, http.StatusOK, channelView(ch), nil)
}

// handleHistory pages backwards through a channel's messages.
//
// Pagination is keyset on the channel sequence rather than an offset: the
// sequence is the only ordering authority, and an offset would shift under a
// client every time a message arrived.
func (s *Server) handleHistory(w http.ResponseWriter, r *http.Request) {
	ch, err := s.svc.Channel(r.Context(), r.PathValue("ref"))
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	q := r.URL.Query()
	limit, err := intQuery(q.Get("limit"), 50)
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	before := int64(0)
	if raw := q.Get("before"); raw != "" {
		before, err = strconv.ParseInt(raw, 10, 64)
		if err != nil || before < 0 {
			badRequest(w, "before must be a non-negative channel sequence")
			return
		}
	}

	result, err := s.svc.History(r.Context(), ch.ID, before, limit)
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	out := make([]MessageView, 0, len(result.Messages))
	for _, m := range result.Messages {
		out = append(out, messageView(m))
	}

	// The service answers whether older messages exist; this layer must not
	// re-derive it from the page size, which is what made the envelope lie
	// about a clamped or exactly-full page. A page with more behind it always
	// has at least one message, so the cursor read below is safe.
	page := &PageInfo{}
	if result.HasMore {
		page.HasMore = true
		page.NextCursor = strconv.FormatInt(result.Messages[0].Seq, 10)
	}
	writeJSON(w, http.StatusOK, out, page)
}

func (s *Server) handleListJobs(w http.ResponseWriter, r *http.Request) {
	ch, err := s.svc.Channel(r.Context(), r.PathValue("ref"))
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	state := model.JobState(r.URL.Query().Get("state"))
	jobs, err := s.svc.ListJobs(r.Context(), ch.ID, state)
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	out := make([]JobView, 0, len(jobs))
	for _, j := range jobs {
		out = append(out, jobView(j))
	}
	writeJSON(w, http.StatusOK, out, nil)
}

// decodeJSON reads and validates a JSON request body, reporting failure to the
// client. It returns false when the caller should stop.
//
// Unknown fields are rejected rather than ignored: a client that misspells
// "dispatch_mode" is asking for behaviour it will not get, and silently
// accepting the request would hide the mistake until someone wondered why the
// channel was in manual mode.
func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	if ct := r.Header.Get("Content-Type"); ct != "" {
		if mediaType, _, _ := strings.Cut(ct, ";"); !strings.EqualFold(strings.TrimSpace(mediaType), "application/json") {
			writeError(w, http.StatusUnsupportedMediaType, APIError{
				Code:    CodeUnsupportedMedia,
				Message: "request body must be application/json",
			})
			return false
		}
	}
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, APIError{
				Code:    CodePayloadTooLarge,
				Message: "request body is too large",
				Details: map[string]string{"limit_bytes": strconv.FormatInt(tooLarge.Limit, 10)},
			})
			return false
		}
		badRequest(w, "request body is not valid JSON: "+err.Error())
		return false
	}
	// One JSON value per request: trailing content means the client sent
	// something other than what it thinks it sent.
	if dec.More() {
		badRequest(w, "request body must contain exactly one JSON object")
		return false
	}
	return true
}

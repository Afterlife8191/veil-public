package httpapi

import (
	"net/http"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/service"
)

// OverrideBody releases a policy-quarantined job.
//
// The reason is required by acceptance scenario 24 and validated in the model,
// not here: an override without an audited justification is the thing the
// operation exists to prevent, and one rule in one place cannot disagree with
// itself.
type OverrideBody struct {
	Reason string `json:"reason"`
}

// JobActionView is the outcome of an owner job action.
type JobActionView struct {
	Job JobView `json:"job"`
	// Interrupted reports that a running provider turn was signalled rather
	// than transitioned. The job is still running when this is true; its final
	// state arrives when the turn commits.
	Interrupted bool `json:"interrupted,omitempty"`
}

func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	id, ok := s.jobRef(w, r)
	if !ok {
		return
	}
	job, err := s.svc.Job(r.Context(), id)
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	writeJSON(w, http.StatusOK, jobView(job), nil)
}

func (s *Server) handleApproveJob(w http.ResponseWriter, r *http.Request) {
	s.jobAction(w, r, func(id model.ID, key model.IdempotencyKey) (service.JobResult, bool, error) {
		return s.svc.ApproveJob(r.Context(), id, key)
	})
}

func (s *Server) handleRejectJob(w http.ResponseWriter, r *http.Request) {
	s.jobAction(w, r, func(id model.ID, key model.IdempotencyKey) (service.JobResult, bool, error) {
		return s.svc.RejectJob(r.Context(), id, key)
	})
}

func (s *Server) handleRetryJob(w http.ResponseWriter, r *http.Request) {
	s.jobAction(w, r, func(id model.ID, key model.IdempotencyKey) (service.JobResult, bool, error) {
		return s.svc.RetryJob(r.Context(), id, key)
	})
}

func (s *Server) handleCancelJob(w http.ResponseWriter, r *http.Request) {
	s.jobAction(w, r, func(id model.ID, key model.IdempotencyKey) (service.JobResult, bool, error) {
		return s.svc.CancelJob(r.Context(), id, key)
	})
}

func (s *Server) handleOverrideJob(w http.ResponseWriter, r *http.Request) {
	var body OverrideBody
	if !decodeJSON(w, r, &body) {
		return
	}
	s.jobAction(w, r, func(id model.ID, key model.IdempotencyKey) (service.JobResult, bool, error) {
		return s.svc.OverrideJob(r.Context(), id, body.Reason, key)
	})
}

// jobAction is the shared shape of every owner lifecycle action.
//
// Sharing it is what keeps the five routes from drifting into five slightly
// different opinions about status codes, replay marking, and error mapping —
// which is the drift the replay-class conformance walk would then have to
// catch one route at a time.
func (s *Server) jobAction(
	w http.ResponseWriter, r *http.Request,
	do func(model.ID, model.IdempotencyKey) (service.JobResult, bool, error),
) {
	id, ok := s.jobRef(w, r)
	if !ok {
		return
	}
	out, replayed, err := do(id, idempotencyKeyFrom(r.Context()))
	if err != nil {
		fail(w, s.log, r, err)
		return
	}
	if replayed {
		markReplayed(w)
	}
	writeJSON(w, http.StatusOK, JobActionView{
		Job:         jobView(out.Job),
		Interrupted: out.Interrupted,
	}, nil)
}

// jobRef parses the {id} path value.
//
// A job is addressed by ID only, with no name form. Unlike a channel it has no
// human-chosen identifier to accept, and inventing one would give the same job
// two spellings for the uniqueness constraints to disagree about.
func (s *Server) jobRef(w http.ResponseWriter, r *http.Request) (model.ID, bool) {
	id, err := model.ParseID(r.PathValue("id"))
	if err != nil {
		fail(w, s.log, r, err)
		return "", false
	}
	return id, true
}

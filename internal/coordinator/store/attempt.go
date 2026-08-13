package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// StartAttemptRequest describes a provider invocation about to begin.
type StartAttemptRequest struct {
	JobID model.ID
	// ConfigRevisionID is the binding configuration this attempt runs under.
	// Leave empty to record the binding's current effective revision, which
	// is what the scheduler wants: the design requires every not-yet-started job to
	// use the effective revision at attempt start, regardless of when its
	// chain began.
	ConfigRevisionID model.ID
	ProviderVersion  string
	Transport        model.Transport
	// ProviderSessionID is the session being resumed, empty for a new one.
	ProviderSessionID model.ProviderSessionID
	Process           model.ProcessIdentity
	Key               model.IdempotencyKey
}

// StartAttempt records a new attempt and moves its job from starting to
// running.
//
// The job must already be in starting: ClaimNextJob is what moves it there,
// and separating the two is what lets the supervisor build the prompt and
// launch the child between the claim and the acknowledgement. The
// attempt's config revision is frozen here, so a configuration change during
// the attempt cannot make it observe a partial configuration (scenario 25).
func (s *Store) StartAttempt(ctx context.Context, req StartAttemptRequest) (model.JobAttempt, bool, error) {
	return idempotent(ctx, s, "attempt.start", req.Key, req, func(tx *sql.Tx) (model.JobAttempt, error) {
		job, err := jobInTx(tx, req.JobID)
		if err != nil {
			return model.JobAttempt{}, err
		}
		if job.State != model.JobStarting {
			return model.JobAttempt{}, fmt.Errorf(
				"%w: job %s is %s; an attempt may only start from starting", ErrConflict, req.JobID, job.State)
		}
		binding, err := bindingInTx(tx, job.BindingID)
		if err != nil {
			return model.JobAttempt{}, err
		}

		revID := req.ConfigRevisionID
		if revID == "" {
			revID = binding.EffectiveConfigRevision
		}
		if revID == "" {
			return model.JobAttempt{}, fmt.Errorf(
				"%w: binding %s has no effective configuration revision", ErrConflict, job.BindingID)
		}
		// A configuration revision is binding-scoped. Running an attempt
		// under another binding's revision would apply the wrong role
		// instructions, permission profile, and model to this turn, so the
		// ownership is checked rather than assumed from a valid-looking ID.
		rev, err := configRevisionInTx(tx, revID)
		if err != nil {
			return model.JobAttempt{}, err
		}
		if rev.BindingID != job.BindingID {
			return model.JobAttempt{}, fmt.Errorf(
				"%w: configuration revision %s belongs to binding %s, not %s",
				ErrConflict, revID, rev.BindingID, job.BindingID)
		}

		// the design: the provider session is owned by the binding. An attempt either
		// starts a new session (empty) or resumes the one the binding recorded;
		// it may not name an arbitrary session, which would resume another
		// channel's conversation under this binding's role.
		if req.ProviderSessionID != "" && req.ProviderSessionID != binding.ProviderSessionID {
			return model.JobAttempt{}, fmt.Errorf(
				"%w: attempt may only resume binding %s's own provider session",
				ErrConflict, job.BindingID)
		}

		var number int
		if err := tx.QueryRow(
			`SELECT COALESCE(MAX(attempt_number), 0) + 1 FROM job_attempts WHERE job_id = ?`, req.JobID,
		).Scan(&number); err != nil {
			return model.JobAttempt{}, fmt.Errorf("%w: allocate attempt number: %w", ErrStore, err)
		}

		now := s.now()
		ts := formatTime(now)
		a := model.JobAttempt{
			ID:                model.NewID(),
			JobID:             req.JobID,
			ChannelID:         job.ChannelID,
			BindingID:         job.BindingID,
			AttemptNumber:     number,
			ConfigRevisionID:  revID,
			Provider:          binding.Provider,
			ProviderVersion:   req.ProviderVersion,
			Transport:         orDefault(req.Transport, binding.Transport),
			State:             model.AttemptInitialState,
			ProviderSessionID: req.ProviderSessionID,
			// A stable per-prompt identity makes duplicate delivery
			// detectable.
			DeliveryID: model.NewID(),
			Process:    req.Process,
			StartedAt:  now,
		}
		if err := a.Validate(); err != nil {
			return model.JobAttempt{}, err
		}

		if _, err := tx.Exec(`INSERT INTO job_attempts
			(id,job_id,channel_id,binding_id,attempt_number,config_revision_id,
			 provider,provider_version,transport,
			 state,provider_session_id,delivery_id,pid,pgid,boot_id,pid_start_ticks,
			 process_executable,diagnostics_json,started_at)
			VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
			a.ID, a.JobID, a.ChannelID, a.BindingID, a.AttemptNumber, a.ConfigRevisionID,
			a.Provider, a.ProviderVersion,
			a.Transport, a.State, nullString(a.ProviderSessionID), a.DeliveryID,
			nullInt(a.Process.PID), nullInt(a.Process.PGID), nullString(a.Process.BootID),
			nullUint(a.Process.StartTicks), nullString(a.Process.Executable),
			a.DiagnosticsJSON, ts); err != nil {
			return model.JobAttempt{}, fmt.Errorf("%w: insert attempt: %w", ErrConflict, err)
		}
		return a, nil
	})
}

// AcknowledgeAttempt moves an attempt and its job to running after structured
// provider acknowledgement.
func (s *Store) AcknowledgeAttempt(ctx context.Context, attemptID model.ID, process model.ProcessIdentity) error {
	return inTx(ctx, s.db, func(tx *sql.Tx) error {
		a, err := attemptInTx(tx, attemptID)
		if err != nil {
			return err
		}
		if err := model.ValidateAttemptTransition(a.State, model.AttemptRunning); err != nil {
			return err
		}
		res, err := tx.Exec(`UPDATE job_attempts
			SET state = 'running', pid = ?, pgid = ?, boot_id = ?, pid_start_ticks = ?,
			    process_executable = ?
			WHERE id = ? AND state = 'starting'`,
			nullInt(process.PID), nullInt(process.PGID), nullString(process.BootID),
			nullUint(process.StartTicks), nullString(process.Executable), attemptID)
		if err != nil {
			return fmt.Errorf("%w: acknowledge attempt: %w", ErrStore, err)
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return fmt.Errorf("%w: attempt %s is not starting", ErrConflict, attemptID)
		}
		return transitionJob(tx, s.now(), transitionRequest{
			JobID:     a.JobID,
			From:      model.JobStarting,
			To:        model.JobRunning,
			ActorType: model.AuthorSystem,
			Reason:    "provider acknowledged the turn",
			DetailJSON: fmt.Sprintf(`{"attempt_id":%q,"attempt_number":%d}`,
				attemptID, a.AttemptNumber),
		})
	})
}

// AttemptResultMessage is the message a finished turn produced.
//
// It carries only what the provider's output decides. Channel, chain, and
// authorship are derived by CompleteAttempt from the attempt itself, never
// from this struct: the design requires agent authorship to come from the active
// attempt, so leaving those fields settable here would reintroduce exactly the
// forgery the rule forbids.
type AttemptResultMessage struct {
	// Kind is chat, or withheld when the secret gate discarded the provider's
	// output and replaced it with a tombstone. Empty means chat; no other
	// value is accepted, and system_event in particular is not a turn result.
	Kind              model.MessageKind
	Body              string
	WithheldFindingID model.ID
	ParentMessageID   model.ID
	// Mentions are the already-resolved downstream mentions of this result.
	// A withheld result must carry none: the design requires a tombstone to
	// "create no downstream jobs", because a mention parsed out of content
	// Veil discarded is not evidence of anything.
	Mentions []MentionRequest
	// Findings are the redacted policy findings this result produced. They
	// commit with the message, which is what makes a tombstone explainable: a
	// withheld message must reference the finding that caused it, and a finding
	// written afterwards would leave a window in which the tombstone existed
	// with nothing to point at.
	//
	// WithheldFindingID may be left empty for a tombstone; the append takes the
	// first of these, which is the only answer a blocking decision can have.
	Findings []FindingRequest
}

// authorship returns the author type and id a result message must carry.
//
// A chat result is the agent's own output and names the binding that produced
// it. A withheld result is not the agent's output at all — the design calls it "a
// tombstone-style system message" because Veil discarded the provider's bytes
// and wrote this record instead. Attributing that replacement to the agent
// would let the audit trail claim the provider said something it did not, and
// hide that a safety gate fired.
func (r AttemptResultMessage) authorship(bindingID model.ID) (model.AuthorType, model.ID, error) {
	switch r.Kind {
	case "", model.MessageChat:
		return model.AuthorAgent, bindingID, nil
	case model.MessageWithheld:
		if len(r.Mentions) > 0 {
			return "", "", fmt.Errorf(
				"%w: a withheld result creates no downstream jobs, got %d mention(s)",
				ErrConflict, len(r.Mentions))
		}
		return model.AuthorSystem, "", nil
	default:
		return "", "", fmt.Errorf("%w: a turn result is chat or withheld, got %q",
			model.ErrInvalidEnum, r.Kind)
	}
}

// CompleteAttemptRequest finishes an attempt and its job together.
type CompleteAttemptRequest struct {
	AttemptID model.ID
	// AttemptState and JobState must be terminal and must describe the same
	// outcome; model.ValidateAttemptOutcome decides the pairing.
	AttemptState model.AttemptState
	JobState     model.JobState
	// ProviderSessionID persists the session this turn established or
	// confirmed. It is written to the binding too, because the binding — not
	// the role name — owns session continuity.
	ProviderSessionID model.ProviderSessionID
	Usage             model.Usage
	DiagnosticsJSON   string
	Reason            string
	// Result is the turn's final message and its downstream work. Nil when the
	// turn produced no usable message — a cancellation or a failure before any
	// output.
	Result *AttemptResultMessage
	Key    model.IdempotencyKey
}

// CompleteAttemptResult is the committed outcome of a finished turn.
type CompleteAttemptResult struct {
	Attempt model.JobAttempt
	// Message is the appended result and the downstream jobs it created, or
	// nil when the request carried no result message.
	Message *AppendMessageResult
}

// CompleteAttempt commits everything a finished provider turn produced in one
// transaction: the attempt's terminal state, its usage, its provider session,
// the agent's final message, that message's resolved mentions and downstream
// jobs, and the job's own terminal state.
//
// The single commit boundary is the point. Splitting it — completing the
// attempt here and appending the result through AppendMessage afterwards —
// leaves a crash window in which a turn is durably finished with its output
// lost, or a result and downstream job exist against a turn that recovery will
// later class as interrupted. Provider output is not reproducible: the design
// refuses to resolve that ambiguity by replaying, so it must never be created.
//
// Persisting the session ID before the next job may start is what makes
// acceptance scenario 8 hold across worker eviction and coordinator restart:
// a turn that completed but whose session was not recorded would resume the
// wrong conversation.
func (s *Store) CompleteAttempt(ctx context.Context, req CompleteAttemptRequest) (CompleteAttemptResult, bool, error) {
	return idempotent(ctx, s, "attempt.complete", req.Key, req, func(tx *sql.Tx) (CompleteAttemptResult, error) {
		a, err := attemptInTx(tx, req.AttemptID)
		if err != nil {
			return CompleteAttemptResult{}, err
		}
		if err := model.ValidateAttemptTransition(a.State, req.AttemptState); err != nil {
			return CompleteAttemptResult{}, err
		}
		if !req.AttemptState.Terminal() {
			return CompleteAttemptResult{}, fmt.Errorf(
				"%w: CompleteAttempt requires a terminal attempt state, got %s", ErrConflict, req.AttemptState)
		}
		// The attempt and its job describe one provider turn. Validating each
		// transition alone would accept a durable audit claiming both that the
		// turn completed and that the job failed, leaving recovery, retry, and
		// usage with no authoritative answer.
		if err := model.ValidateAttemptOutcome(req.AttemptState, req.JobState); err != nil {
			return CompleteAttemptResult{}, err
		}
		job, err := jobInTx(tx, a.JobID)
		if err != nil {
			return CompleteAttemptResult{}, err
		}
		binding, err := bindingInTx(tx, job.BindingID)
		if err != nil {
			return CompleteAttemptResult{}, err
		}

		// A successful turn must leave its output and its session behind. Both
		// are refused before any row changes, so the alternative — a durably
		// successful turn whose result is absent and cannot be replayed
		// — is not a state this operation can produce.
		if req.AttemptState.RequiresResult() {
			if req.Result == nil {
				return CompleteAttemptResult{}, fmt.Errorf(
					"%w: attempt outcome %s requires a result message", ErrConflict, req.AttemptState)
			}
			if err := requireSessionContinuity(a, binding, req.ProviderSessionID); err != nil {
				return CompleteAttemptResult{}, err
			}
		}

		// the design: an agent result caught by the pre-persistence secret gate
		// becomes a system tombstone, creates no downstream jobs, AND marks
		// the turn completed_with_warning. Recording it as a plain completion
		// drops the one signal that tells an owner and the recovery path that
		// a security gate discarded the provider's output. Chat stays
		// compatible with either successful outcome: a non-secret warning can
		// still carry retained text.
		if req.Result != nil && req.Result.Kind == model.MessageWithheld &&
			req.AttemptState != model.AttemptCompletedWithWarn {
			return CompleteAttemptResult{}, fmt.Errorf(
				"%w: a withheld result marks the turn %s, not %s",
				ErrConflict, model.AttemptCompletedWithWarn, req.AttemptState)
		}

		now := s.now()
		ts := formatTime(now)

		if req.ProviderSessionID != "" {
			if _, err := model.ParseProviderSessionID(req.ProviderSessionID.String()); err != nil {
				return CompleteAttemptResult{}, err
			}
		}

		res, err := tx.Exec(`UPDATE job_attempts
			SET state = ?, provider_session_id = COALESCE(?, provider_session_id),
			    usage_input_tokens = ?, usage_output_tokens = ?,
			    usage_cache_create_tokens = ?, usage_cache_read_tokens = ?,
			    diagnostics_json = ?, ended_at = ?
			WHERE id = ? AND state = ?`,
			req.AttemptState, nullString(req.ProviderSessionID),
			usageArg(req.Usage, "input"), usageArg(req.Usage, "output"),
			usageArg(req.Usage, "cache_create"), usageArg(req.Usage, "cache_read"),
			req.DiagnosticsJSON, ts, req.AttemptID, a.State)
		if err != nil {
			return CompleteAttemptResult{}, fmt.Errorf("%w: complete attempt: %w", ErrStore, err)
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return CompleteAttemptResult{}, fmt.Errorf("%w: attempt %s is no longer %s",
				ErrConflict, req.AttemptID, a.State)
		}

		if req.ProviderSessionID != "" {
			if err := setBindingSession(tx, ts, job.BindingID, req.ProviderSessionID); err != nil {
				return CompleteAttemptResult{}, err
			}
		}

		out := CompleteAttemptResult{}
		if req.Result != nil {
			// Authorship is derived here, not accepted: the message belongs to
			// this attempt's channel and chain, and it is the agent's own
			// output only when Veil kept that output.
			authorType, authorID, aerr := req.Result.authorship(job.BindingID)
			if aerr != nil {
				return CompleteAttemptResult{}, aerr
			}
			appended, aerr := s.appendMessageTx(tx, AppendMessageRequest{
				ChannelID:         job.ChannelID,
				Kind:              req.Result.Kind,
				Origin:            model.OriginNative,
				AuthorType:        authorType,
				AuthorID:          authorID,
				Body:              req.Result.Body,
				ParentMessageID:   req.Result.ParentMessageID,
				WithheldFindingID: req.Result.WithheldFindingID,
				TriggerJobID:      job.ID,
				Mentions:          req.Result.Mentions,
				Findings:          req.Result.Findings,
			})
			if aerr != nil {
				return CompleteAttemptResult{}, aerr
			}
			out.Message = &appended
		}

		if err := transitionJob(tx, now, transitionRequest{
			JobID:     a.JobID,
			From:      job.State,
			To:        req.JobState,
			ActorType: model.AuthorSystem,
			Reason:    req.Reason,
			DetailJSON: fmt.Sprintf(`{"attempt_id":%q,"attempt_number":%d}`,
				req.AttemptID, a.AttemptNumber),
		}); err != nil {
			return CompleteAttemptResult{}, err
		}
		if out.Attempt, err = attemptInTx(tx, req.AttemptID); err != nil {
			return CompleteAttemptResult{}, err
		}
		return out, nil
	})
}

// requireSessionContinuity checks that a successful turn leaves the binding
// pointing at the conversation that turn actually used.
//
// The question is not "does the binding have a session" — it is "is the
// session the binding holds the one this attempt ran on". Those differ in
// exactly the case that matters: an attempt started with no session is
// starting a *new* conversation, so a binding that still holds the previous
// one is stale, not satisfied. Accepting it would leave the next turn
// resuming the pre-attempt conversation and mixing two tasks' context.
//
// Hence the rule is keyed on what the attempt recorded at start, never on the
// binding's current value alone:
//
// - an attempt that started a new session must report the session it
// established; there is nothing else that could know it;
// - an attempt that resumed a session may omit it only while the binding
// still owns that same session. If it changed mid-attempt — a reset, or
// another path reassigning it — the completion must state which session
// it used rather than inheriting whatever is there now.
func requireSessionContinuity(
	a model.JobAttempt, binding model.Binding, reported model.ProviderSessionID,
) error {
	if reported != "" {
		return nil
	}
	if a.ProviderSessionID == "" {
		return fmt.Errorf(
			"%w: attempt %s started a new provider session and must report it before completing successfully",
			ErrConflict, a.ID)
	}
	if binding.ProviderSessionID != a.ProviderSessionID {
		return fmt.Errorf(
			"%w: binding %s no longer holds the session attempt %s resumed; "+
				"the completion must report the session it used",
			ErrConflict, binding.ID, a.ID)
	}
	return nil
}

// setBindingSession writes a binding's provider session, refusing one already
// owned by another binding.
//
// The partial unique index on (provider, provider_session_id) is the
// unbypassable half; this turns its constraint failure into an actionable
// error naming the conflict.
func setBindingSession(tx *sql.Tx, ts string, bindingID model.ID, session model.ProviderSessionID) error {
	var owner model.ID
	err := tx.QueryRow(`SELECT b.id FROM bindings b
		WHERE b.provider_session_id = ? AND b.id <> ?
		  AND b.provider = (SELECT provider FROM bindings WHERE id = ?)`,
		session.String(), bindingID, bindingID).Scan(&owner)
	switch {
	case err == nil:
		return fmt.Errorf("%w: provider session is already owned by binding %s", ErrConflict, owner)
	case errors.Is(err, sql.ErrNoRows):
	default:
		return fmt.Errorf("%w: check provider session ownership: %w", ErrStore, err)
	}

	res, err := tx.Exec(`UPDATE bindings SET provider_session_id = ?, updated_at = ? WHERE id = ?`,
		session.String(), ts, bindingID)
	if err != nil {
		return fmt.Errorf("%w: persist provider session: %w", ErrConflict, err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return fmt.Errorf("%w: binding %s", ErrNotFound, bindingID)
	}
	return nil
}

// usageArg returns a NULL-able usage counter.
//
// A metric the provider did not report stays NULL rather than becoming zero,
// which would silently understate usage.
func usageArg(u model.Usage, field string) any {
	if u.Available == nil || !u.Available[field] {
		return nil
	}
	switch field {
	case "input":
		return u.InputTokens
	case "output":
		return u.OutputTokens
	case "cache_create":
		return u.CacheCreateTokens
	case "cache_read":
		return u.CacheReadTokens
	}
	return nil
}

func nullInt(v int) any {
	if v == 0 {
		return nil
	}
	return v
}

func nullUint(v uint64) any {
	if v == 0 {
		return nil
	}
	return int64(v)
}

const attemptColumns = `id,job_id,channel_id,binding_id,attempt_number,config_revision_id,
	provider,provider_version,
	transport,state,provider_session_id,delivery_id,pid,pgid,boot_id,pid_start_ticks,
	process_executable,usage_input_tokens,usage_output_tokens,usage_cache_create_tokens,
	usage_cache_read_tokens,diagnostics_json,started_at,ended_at`

func scanAttempt(row interface{ Scan(...any) error }) (model.JobAttempt, error) {
	var (
		a                         model.JobAttempt
		session, bootID, procExe  sql.NullString
		pid, pgid, ticks          sql.NullInt64
		uin, uout, ucreate, uread sql.NullInt64
		startedAt                 string
		endedAt                   sql.NullString
	)
	err := row.Scan(&a.ID, &a.JobID, &a.ChannelID, &a.BindingID, &a.AttemptNumber,
		&a.ConfigRevisionID, &a.Provider,
		&a.ProviderVersion, &a.Transport, &a.State, &session, &a.DeliveryID,
		&pid, &pgid, &bootID, &ticks, &procExe,
		&uin, &uout, &ucreate, &uread, &a.DiagnosticsJSON, &startedAt, &endedAt)
	if err != nil {
		return model.JobAttempt{}, err
	}
	a.ProviderSessionID = scanString[model.ProviderSessionID](session)
	a.Process = model.ProcessIdentity{
		PID:        int(pid.Int64),
		PGID:       int(pgid.Int64),
		BootID:     scanString[string](bootID),
		StartTicks: uint64(ticks.Int64),
		Executable: scanString[string](procExe),
	}
	a.Usage = model.Usage{Available: map[string]bool{}}
	for _, f := range []struct {
		name string
		col  sql.NullInt64
		dst  *int64
	}{
		{"input", uin, &a.Usage.InputTokens},
		{"output", uout, &a.Usage.OutputTokens},
		{"cache_create", ucreate, &a.Usage.CacheCreateTokens},
		{"cache_read", uread, &a.Usage.CacheReadTokens},
	} {
		if f.col.Valid {
			*f.dst = f.col.Int64
			a.Usage.Available[f.name] = true
		}
	}
	if a.StartedAt, err = parseTime(startedAt); err != nil {
		return model.JobAttempt{}, err
	}
	if endedAt.Valid {
		if a.EndedAt, err = parseTime(endedAt.String); err != nil {
			return model.JobAttempt{}, err
		}
	}
	return a, nil
}

func attemptInTx(tx *sql.Tx, id model.ID) (model.JobAttempt, error) {
	row := tx.QueryRow(`SELECT `+attemptColumns+` FROM job_attempts WHERE id = ?`, id)
	a, err := scanAttempt(row)
	if errors.Is(err, sql.ErrNoRows) {
		return model.JobAttempt{}, fmt.Errorf("%w: attempt %s", ErrNotFound, id)
	}
	if err != nil {
		return model.JobAttempt{}, fmt.Errorf("%w: read attempt: %w", ErrStore, err)
	}
	return a, nil
}

// Attempt returns one attempt by ID.
func (s *Store) Attempt(ctx context.Context, id model.ID) (model.JobAttempt, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+attemptColumns+` FROM job_attempts WHERE id = ?`, id)
	a, err := scanAttempt(row)
	if errors.Is(err, sql.ErrNoRows) {
		return model.JobAttempt{}, fmt.Errorf("%w: attempt %s", ErrNotFound, id)
	}
	if err != nil {
		return model.JobAttempt{}, fmt.Errorf("%w: read attempt: %w", ErrStore, err)
	}
	return a, nil
}

// Attempts returns a job's attempts in order.
func (s *Store) Attempts(ctx context.Context, jobID model.ID) ([]model.JobAttempt, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+attemptColumns+` FROM job_attempts WHERE job_id = ? ORDER BY attempt_number`, jobID)
	if err != nil {
		return nil, fmt.Errorf("%w: list attempts: %w", ErrStore, err)
	}
	defer rows.Close()
	var out []model.JobAttempt
	for rows.Next() {
		a, err := scanAttempt(rows)
		if err != nil {
			return nil, fmt.Errorf("%w: scan attempt: %w", ErrStore, err)
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

// --- Retained events and durable cursors -------------------------------

// AppendAttemptEvent commits one sanitized provider activity record and
// allocates its durable stream cursor.
//
// the design requires the record to be sanitized and committed before it is
// published, and the cursor to be durable so channel, role, and job watchers
// can reconnect without relying on timestamps or provider ordering. The
// cursor is allocated from a counter row inside this transaction, so a cursor
// is never handed out for an event that was not committed.
//
// Sanitization itself belongs to the event pipeline; this layer refuses to
// store a withheld event carrying a payload, which the schema also enforces.
func (s *Store) AppendAttemptEvent(
	ctx context.Context, attemptID model.ID, kind model.AttemptEventKind,
	providerEventType, payloadJSON string,
) (model.AttemptEvent, error) {
	var out model.AttemptEvent
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		cursor, err := nextCounter(tx, counterEventCursor)
		if err != nil {
			return err
		}
		var seq int64
		if err := tx.QueryRow(
			`SELECT COALESCE(MAX(seq), 0) + 1 FROM attempt_events WHERE attempt_id = ?`, attemptID,
		).Scan(&seq); err != nil {
			return fmt.Errorf("%w: allocate attempt event seq: %w", ErrStore, err)
		}

		now := s.now()
		e := model.AttemptEvent{
			ID:                model.NewID(),
			AttemptID:         attemptID,
			Seq:               seq,
			Kind:              kind,
			Cursor:            cursor,
			ProviderEventType: providerEventType,
			PayloadJSON:       payloadJSON,
			CreatedAt:         now,
		}
		if err := e.Validate(); err != nil {
			return err
		}
		if _, err := tx.Exec(`INSERT INTO attempt_events
			(id,attempt_id,seq,kind,cursor,provider_event_type,payload_json,created_at)
			VALUES (?,?,?,?,?,?,?,?)`,
			e.ID, e.AttemptID, e.Seq, e.Kind, e.Cursor,
			e.ProviderEventType, e.PayloadJSON, formatTime(now)); err != nil {
			return fmt.Errorf("%w: append attempt event: %w", ErrConflict, err)
		}
		out = e
		return nil
	})
	return out, err
}

// AttemptEventsSince returns retained events after a durable cursor.
//
// Callers reconnect on the cursor they last saw, which is why the comparison
// is strictly greater-than: replaying the last delivered event would duplicate
// output in a watch stream.
func (s *Store) AttemptEventsSince(
	ctx context.Context, attemptID model.ID, afterCursor int64, limit int,
) ([]model.AttemptEvent, error) {
	if limit <= 0 {
		limit = 200
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT id,attempt_id,seq,kind,cursor,provider_event_type,payload_json,created_at
		FROM attempt_events WHERE attempt_id = ? AND cursor > ?
		ORDER BY cursor LIMIT ?`, attemptID, afterCursor, limit)
	if err != nil {
		return nil, fmt.Errorf("%w: read attempt events: %w", ErrStore, err)
	}
	defer rows.Close()

	var out []model.AttemptEvent
	for rows.Next() {
		var (
			e         model.AttemptEvent
			createdAt string
		)
		if err := rows.Scan(&e.ID, &e.AttemptID, &e.Seq, &e.Kind, &e.Cursor,
			&e.ProviderEventType, &e.PayloadJSON, &createdAt); err != nil {
			return nil, fmt.Errorf("%w: scan attempt event: %w", ErrStore, err)
		}
		if e.CreatedAt, err = parseTime(createdAt); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

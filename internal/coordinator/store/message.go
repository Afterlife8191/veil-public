package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// MentionRequest is one already-resolved mention to persist alongside a
// message.
//
// The policy decision is the caller's: unknown role, disabled binding,
// cross-channel, self, and forbidden handoff are resolved above this layer,
// as is quarantine for an injection or medium-confidence secret finding. The
// store owns the decisions that must be transactional — chain budget
// reservation and the resulting quarantined(limit) — because the design requires
// them to happen in the same transaction as message and job creation.
type MentionRequest struct {
	TargetRole        model.Name
	Task              string
	RequestedPriority model.Priority
	EffectivePriority model.Priority
	Resolution        model.MentionResolution
	ResolutionDetail  string
	// BindingID is required when Resolution creates a job.
	BindingID model.ID
	// JobState is the state the job is created in: queued, awaiting_approval,
	// or quarantined. The store may still downgrade it to quarantined(limit).
	JobState        model.JobState
	QuarantineCause model.QuarantineCause
}

// FindingRequest is one redacted policy finding to persist with a message.
//
// It carries no IDs: the store mints the finding's own and attaches the
// message's, so a caller cannot record a finding against another channel's
// message. It also carries no raw match — there is no field for one, which is
// the strongest form the guarantee takes.
type FindingRequest struct {
	Category    string
	Rule        string
	Confidence  model.FindingConfidence
	Disposition model.FindingDisposition
	Location    string
	// RedactedSnippet is redacted evidence and must never reconstruct the
	// match.
	RedactedSnippet string
}

// AppendMessageRequest describes one message and its resolved mentions.
type AppendMessageRequest struct {
	ChannelID model.ID
	Kind      model.MessageKind
	Origin    model.MessageOrigin
	// AuthorType and AuthorID must already be derived from the authenticated
	// operation. No field here may be populated from caller-supplied request
	// data.
	AuthorType        model.AuthorType
	AuthorID          model.ID
	Body              string
	ParentMessageID   model.ID
	WithheldFindingID model.ID
	LegacyJSON        string
	Key               model.IdempotencyKey

	// TriggerJobID makes this message the result of an agent turn: it
	// inherits that job's chain and takes its handoff depth plus one. Empty
	// mints a new chain, which is what every human message does — including
	// one that creates no job.
	TriggerJobID model.ID

	Mentions []MentionRequest

	// Findings are the policy findings this message produced. They commit with
	// the message, so a stored message can never be missing the security record
	// that explains why its jobs were held — or, for a withheld tombstone, why
	// it has no body.
	//
	// A withheld message references the first of them. The gate that withholds
	// a result always produces at least one blocking finding, and the tombstone
	// exists to point at it; requiring the caller to thread an index back into
	// a list the store is about to mint IDs for would be ceremony around a fact
	// with only one possible answer.
	Findings []FindingRequest
}

// AppendMessageResult is the committed outcome of an append.
type AppendMessageResult struct {
	Message  model.Message
	Mentions []model.Mention
	Jobs     []model.Job
	// Findings are the policy findings committed with the message, with the
	// IDs the store minted.
	Findings []model.Finding
	// ChainExhausted reports that this append consumed the chain's last
	// depth or job-count budget.
	ChainExhausted bool
}

// AppendMessage allocates a sequence, mints or inherits a chain, appends the
// message, resolves mentions, and creates or quarantines jobs — all in one
// transaction.
//
// This is the store half of acceptance scenario 2: an agent's message and its
// downstream job appear atomically or not at all. It is also where the chain
// budget is reserved, so two concurrent appends cannot both pass a check that
// only one of them had room for.
func (s *Store) AppendMessage(ctx context.Context, req AppendMessageRequest) (AppendMessageResult, bool, error) {
	return idempotent(ctx, s, OpMessageAppend, req.Key, req, func(tx *sql.Tx) (AppendMessageResult, error) {
		return s.appendMessageTx(tx, req)
	})
}

// appendMessageTx is AppendMessage's body, inside a caller's transaction.
//
// It is separate so an operation that must commit a message *together with*
// other work — an agent turn's completion, above all — can reuse it without
// nesting one public operation inside another, which would give the inner call
// its own idempotency record and its own commit boundary.
func (s *Store) appendMessageTx(tx *sql.Tx, req AppendMessageRequest) (AppendMessageResult, error) {
	ch, err := lockChannel(tx, req.ChannelID)
	if err != nil {
		return AppendMessageResult{}, err
	}

	// the design: the triggering message is never truncated. An oversized
	// message is rejected before any job is created, and before a
	// sequence is allocated, so a refused post leaves no gap in the
	// channel's ordering.
	if len(req.Body) > ch.Limits.MaxMessageBytes {
		return AppendMessageResult{}, fmt.Errorf(
			"%w: message body is %d bytes, over the channel limit of %d",
			ErrConflict, len(req.Body), ch.Limits.MaxMessageBytes)
	}

	// Channel scoping is the project-data isolation boundary, so
	// every relationship this append assembles must stay inside one
	// channel. The schema enforces the same rules with composite foreign
	// keys; checking here first turns an opaque constraint failure into an
	// actionable error and refuses the work before any row is written.
	if err := requireSameChannel(tx, req); err != nil {
		return AppendMessageResult{}, err
	}

	messageID := model.NewID()
	now := s.now()
	ts := formatTime(now)

	chainID, depth, err := resolveChain(tx, ts, req, messageID)
	if err != nil {
		return AppendMessageResult{}, err
	}

	seq, err := allocateSequence(tx, req.ChannelID)
	if err != nil {
		return AppendMessageResult{}, err
	}

	// Findings are minted before the message because a withheld tombstone must
	// reference one, and the model refuses a tombstone that does not. The rows
	// go in after the message: both foreign keys between them are deferred, so
	// the order inside the transaction is free, and the commit still fails if
	// either reference dangles.
	findings := make([]model.Finding, 0, len(req.Findings))
	for _, f := range req.Findings {
		findings = append(findings, model.Finding{
			ID:              model.NewID(),
			ChannelID:       req.ChannelID,
			MessageID:       messageID,
			Category:        f.Category,
			Rule:            f.Rule,
			Confidence:      f.Confidence,
			Disposition:     f.Disposition,
			Location:        f.Location,
			RedactedSnippet: f.RedactedSnippet,
			CreatedAt:       now,
		})
	}
	withheldFindingID := req.WithheldFindingID
	if req.Kind == model.MessageWithheld && withheldFindingID == "" && len(findings) > 0 {
		withheldFindingID = findings[0].ID
	}

	msg := model.Message{
		ID:                messageID,
		ChannelID:         req.ChannelID,
		Seq:               seq,
		Kind:              orDefault(req.Kind, model.MessageChat),
		Origin:            orDefault(req.Origin, model.OriginNative),
		AuthorType:        req.AuthorType,
		AuthorID:          req.AuthorID,
		Body:              req.Body,
		ParentMessageID:   req.ParentMessageID,
		ChainID:           chainID,
		RequestKey:        req.Key,
		WithheldFindingID: withheldFindingID,
		LegacyJSON:        req.LegacyJSON,
		CreatedAt:         now,
	}
	if err := msg.Validate(); err != nil {
		return AppendMessageResult{}, err
	}
	if _, err := tx.Exec(`INSERT INTO messages
		(id,channel_id,seq,kind,origin,author_type,author_id,body,parent_message_id,
		 chain_id,request_key,withheld_finding_id,legacy_json,created_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		msg.ID, msg.ChannelID, msg.Seq, msg.Kind, msg.Origin, msg.AuthorType,
		nullString(msg.AuthorID), msg.Body, nullString(msg.ParentMessageID),
		nullString(msg.ChainID), nullString(msg.RequestKey), nullString(msg.WithheldFindingID),
		nullString(msg.LegacyJSON), ts); err != nil {
		return AppendMessageResult{}, fmt.Errorf("%w: append message: %w", ErrConflict, err)
	}

	for _, f := range findings {
		if err := insertFinding(tx, f); err != nil {
			return AppendMessageResult{}, err
		}
	}

	res := AppendMessageResult{Message: msg, Findings: findings}
	seenRole := map[model.Name]bool{}

	for _, m := range req.Mentions {
		// the design: a message may target each role only once. Rejecting here
		// gives an actionable error; the UNIQUE index behind it makes the
		// rule unbypassable.
		if seenRole[m.TargetRole] {
			return AppendMessageResult{}, fmt.Errorf(
				"%w: message targets role %q more than once", ErrConflict, m.TargetRole)
		}
		seenRole[m.TargetRole] = true

		mention, job, exhausted, err := s.resolveMention(tx, ts, ch, msg, depth, m)
		if err != nil {
			return AppendMessageResult{}, err
		}
		res.Mentions = append(res.Mentions, mention)
		if job != nil {
			res.Jobs = append(res.Jobs, *job)
		}
		res.ChainExhausted = res.ChainExhausted || exhausted
	}

	if res.ChainExhausted {
		if _, err := tx.Exec(`UPDATE chains SET state = 'exhausted' WHERE id = ?`, chainID); err != nil {
			return AppendMessageResult{}, fmt.Errorf("%w: mark chain exhausted: %w", ErrStore, err)
		}
	}
	return res, nil
}

// requireSameChannel refuses an append whose trigger job, author binding, or
// mention targets live in a different channel.
//
// Phase 1 forbids cross-channel work outright. A policy or
// service bug that resolved a mention to another channel's binding would
// otherwise create runnable work that reads one project's context under
// another project's role, which is exactly the isolation the channel boundary
// exists to provide.
func requireSameChannel(tx *sql.Tx, req AppendMessageRequest) error {
	check := func(what string, id model.ID, table string) error {
		if id == "" {
			return nil
		}
		var channelID model.ID
		// nolint:gosec // table is a package-internal literal, never caller data
		err := tx.QueryRow(`SELECT channel_id FROM `+table+` WHERE id = ?`, id).Scan(&channelID)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: %s %s", ErrNotFound, what, id)
		}
		if err != nil {
			return fmt.Errorf("%w: read %s channel: %w", ErrStore, what, err)
		}
		if channelID != req.ChannelID {
			return fmt.Errorf("%w: %s %s belongs to channel %s, not %s",
				ErrConflict, what, id, channelID, req.ChannelID)
		}
		return nil
	}

	if err := check("trigger job", req.TriggerJobID, "jobs"); err != nil {
		return err
	}
	if err := check("author binding", req.AuthorID, "bindings"); err != nil {
		return err
	}
	if err := check("parent message", req.ParentMessageID, "messages"); err != nil {
		return err
	}
	// A tombstone's finding is a security record about this channel's own
	// content; citing another channel's finding would attach one project's
	// security disposition to another project's message.
	if err := check("withheld finding", req.WithheldFindingID, "findings"); err != nil {
		return err
	}
	for _, m := range req.Mentions {
		if err := check("mention binding", m.BindingID, "bindings"); err != nil {
			return err
		}
	}
	return nil
}

// resolveChain mints a new chain for a human root or inherits the triggering
// job's chain for an agent result.
func resolveChain(tx *sql.Tx, ts string, req AppendMessageRequest, messageID model.ID) (model.ID, int, error) {
	if req.TriggerJobID == "" {
		// An administrative system event is caused by no job and roots no work,
		// so it belongs to no chain. The trigger job is the whole of the
		// distinction the design draws: a system message emitted while executing
		// one falls through to the inheritance below, and every other author
		// mints. Minting for configuration events satisfied the old NOT NULL
		// while contradicting what a chain means — each was a permanently
		// zero-job row.
		if req.AuthorType == model.AuthorSystem {
			return "", 0, nil
		}
		// Every human message mints a new chain, including one that creates
		// no job. The chain's root reference is deferred, so it may name a
		// message inserted later in this same transaction.
		chainID := model.NewID()
		if _, err := tx.Exec(`INSERT INTO chains (id,channel_id,root_message_id,job_count,state,created_at)
			VALUES (?,?,?,0,'active',?)`, chainID, req.ChannelID, messageID, ts); err != nil {
			return "", 0, fmt.Errorf("%w: mint chain: %w", ErrStore, err)
		}
		return chainID, 0, nil
	}

	trigger, err := jobInTx(tx, req.TriggerJobID)
	if err != nil {
		return "", 0, err
	}
	// Messages and jobs produced by an agent turn inherit the triggering
	// job's chain; they never mint a new one.
	return trigger.ChainID, trigger.HandoffDepth + 1, nil
}

// allocateSequence takes the next channel-local sequence number.
//
// The read and the increment are one statement, so two concurrent appends
// cannot receive the same sequence. The integer sequence is the only channel
// ordering authority, so a duplicate here would corrupt history
// ordering in a way timestamps could not repair.
func allocateSequence(tx *sql.Tx, channelID model.ID) (int64, error) {
	var next int64
	err := tx.QueryRow(
		`UPDATE channels SET next_seq = next_seq + 1 WHERE id = ? RETURNING next_seq`, channelID,
	).Scan(&next)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, fmt.Errorf("%w: channel %s", ErrNotFound, channelID)
	}
	if err != nil {
		return 0, fmt.Errorf("%w: allocate channel sequence: %w", ErrStore, err)
	}
	return next - 1, nil
}

// resolveMention persists one mention and, when the resolution calls for it,
// its job — reserving the chain budget in the same transaction.
func (s *Store) resolveMention(
	tx *sql.Tx, ts string, ch model.Channel, msg model.Message, depth int, req MentionRequest,
) (model.Mention, *model.Job, bool, error) {
	effective := req.EffectivePriority
	if effective == "" {
		effective = model.PriorityNormal
	}
	requested := req.RequestedPriority
	if requested == "" {
		requested = effective
	}

	// the design: agent-originated mentions always have effective priority normal.
	// The clamp itself belongs to policy, but refusing to store an escalated
	// one here means no policy bug can put agent work ahead of owner work.
	if msg.AuthorType == model.AuthorAgent && effective == model.PriorityUrgent {
		return model.Mention{}, nil, false, fmt.Errorf(
			"%w: an agent-originated mention may not have effective priority urgent", ErrConflict)
	}

	mention := model.Mention{
		ID:                model.NewID(),
		MessageID:         msg.ID,
		ChannelID:         msg.ChannelID,
		TargetRole:        req.TargetRole,
		Task:              req.Task,
		RequestedPriority: requested,
		EffectivePriority: effective,
		Resolution:        req.Resolution,
		ResolutionDetail:  req.ResolutionDetail,
		CreatedAt:         msg.CreatedAt,
	}

	var (
		job       *model.Job
		exhausted bool
	)
	if req.Resolution.CreatesJob() {
		j, ex, err := s.createJob(tx, ts, ch, msg, mention, depth, req)
		if err != nil {
			return model.Mention{}, nil, false, err
		}
		job, exhausted = &j, ex
		mention.JobID = j.ID
		// A job downgraded to quarantined(limit) must report that as its
		// resolution, or the mention would claim work that cannot run.
		if j.State == model.JobQuarantined && j.QuarantineCause == model.QuarantineLimit {
			mention.Resolution = model.ResolutionQuarantinedLimit
		}
	}

	if err := mention.Validate(); err != nil {
		return model.Mention{}, nil, false, err
	}
	if _, err := tx.Exec(`INSERT INTO mentions
		(id,message_id,channel_id,target_role,task,requested_priority,effective_priority,
		 resolution,resolution_detail,job_id,created_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?)`,
		mention.ID, mention.MessageID, mention.ChannelID, mention.TargetRole.String(),
		mention.Task, mention.RequestedPriority, mention.EffectivePriority,
		mention.Resolution, mention.ResolutionDetail, nullString(mention.JobID), ts); err != nil {
		return model.Mention{}, nil, false, fmt.Errorf("%w: insert mention: %w", ErrConflict, err)
	}
	return mention, job, exhausted, nil
}

// createJob reserves chain budget and inserts the job.
//
// the design: chain creation, depth assignment, and job-count reservation occur in
// the same transaction as message and job creation. A job that would exceed
// either limit is recorded as quarantined(limit) — counted for audit, unable
// to create further automatic work, and not overridable.
func (s *Store) createJob(
	tx *sql.Tx, ts string, ch model.Channel, msg model.Message,
	mention model.Mention, depth int, req MentionRequest,
) (model.Job, bool, error) {
	if req.BindingID == "" {
		return model.Job{}, false, fmt.Errorf(
			"%w: resolution %q requires a binding", model.ErrInvalidRecord, req.Resolution)
	}

	state := req.JobState
	cause := req.QuarantineCause
	if state == "" {
		state = model.JobQueued
	}

	// Reserve one chain slot. A fan-out to N roles consumes N slots, which
	// falls out of doing this once per resolved mention.
	var jobCount int
	if err := tx.QueryRow(`SELECT job_count FROM chains WHERE id = ?`, msg.ChainID).Scan(&jobCount); err != nil {
		return model.Job{}, false, fmt.Errorf("%w: read chain job count: %w", ErrStore, err)
	}

	// the design lists three limits whose breach quarantines the job. Two of them —
	// depth and per-chain job count — also exhaust the chain, because they are
	// properties of the chain that no later event repairs. The third is not:
	// a binding's queue drains, so a full queue says nothing about the chain
	// and must not mark it exhausted.
	//
	// The job is still quarantined(limit) rather than held, and the difference
	// from the hourly budget of the design is worth naming because the two look
	// alike. A budgeted job already exists and simply waits for the window to
	// roll. A job over the queue bound is being created now and has nowhere to
	// wait — the choice is to quarantine it visibly or to drop the mention, and
	// the design requires that it "never disappears".
	var (
		exhausted   bool
		limitReason string
	)
	switch {
	case depth > ch.Limits.MaxHandoffDepth:
		limitReason = fmt.Sprintf("chain handoff depth %d exceeds the limit of %d",
			depth, ch.Limits.MaxHandoffDepth)
		exhausted = true
	case jobCount+1 > ch.Limits.MaxJobsPerChain:
		limitReason = fmt.Sprintf("chain job count would exceed the limit of %d",
			ch.Limits.MaxJobsPerChain)
		exhausted = true
	default:
		var queued int
		if err := tx.QueryRow(
			`SELECT COUNT(*) FROM jobs WHERE binding_id = ? AND state = 'queued'`, req.BindingID,
		).Scan(&queued); err != nil {
			return model.Job{}, false, fmt.Errorf("%w: count queued jobs: %w", ErrStore, err)
		}
		if queued >= ch.Limits.MaxQueuedPerBinding {
			limitReason = fmt.Sprintf("the %q binding already has %d queued jobs, the channel's limit",
				mention.TargetRole, queued)
		}
	}
	if limitReason != "" {
		// Terminal: the override operation must reject this cause, and
		// continuing requires a new owner message and chain.
		state = model.JobQuarantined
		cause = model.QuarantineLimit
	}

	if err := model.ValidateJobCreation(state, cause); err != nil {
		return model.Job{}, false, err
	}

	var queueSeq any
	if state == model.JobQueued {
		v, err := nextCounter(tx, counterQueueSeq)
		if err != nil {
			return model.Job{}, false, err
		}
		queueSeq = v
	}

	job := model.Job{
		ID:              model.NewID(),
		ChannelID:       msg.ChannelID,
		BindingID:       req.BindingID,
		Kind:            model.JobKindMention,
		ChainID:         msg.ChainID,
		HandoffDepth:    depth,
		OriginMentionID: mention.ID,
		State:           state,
		QuarantineCause: cause,
		Priority:        mention.EffectivePriority,
		CreatedAt:       msg.CreatedAt,
		UpdatedAt:       msg.CreatedAt,
	}
	if err := job.Validate(); err != nil {
		return model.Job{}, false, err
	}

	if _, err := tx.Exec(`INSERT INTO jobs
		(id,channel_id,binding_id,kind,chain_id,handoff_depth,origin_mention_id,
		 state,quarantine_cause,priority,queue_seq,created_at,updated_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		job.ID, job.ChannelID, job.BindingID, job.Kind, job.ChainID, job.HandoffDepth,
		job.OriginMentionID, job.State, nullString(job.QuarantineCause),
		job.Priority, queueSeq, ts, ts); err != nil {
		return model.Job{}, false, fmt.Errorf("%w: insert job: %w", ErrConflict, err)
	}

	// The slot is consumed even when the job is quarantined, so a chain
	// cannot be probed repeatedly for free.
	if _, err := tx.Exec(`UPDATE chains SET job_count = job_count + 1 WHERE id = ?`, msg.ChainID); err != nil {
		return model.Job{}, false, fmt.Errorf("%w: reserve chain slot: %w", ErrStore, err)
	}

	reason := "created"
	if limitReason != "" {
		reason = limitReason
	}
	if err := appendJobEvent(tx, ts, model.JobEvent{
		JobID:     job.ID,
		Kind:      model.JobEventStateChange,
		ToState:   state,
		ActorType: msg.AuthorType,
		ActorID:   msg.AuthorID,
		Reason:    reason,
	}); err != nil {
		return model.Job{}, false, err
	}
	return job, exhausted, nil
}

// RecordFinding persists one redacted finding outside a message append.
//
// The append path commits a message's findings with the message, because a
// stored message must never be missing the security record explaining why its
// jobs were held. A turn's findings have no message to commit with: the ones
// that matter attach to the job and the attempt, and the blocking case is
// already carried inside the completion transaction as a tombstone. This is the
// remaining, advisory case.
//
// It takes a fully formed record so the caller decides the scope. There is
// still no field for a raw match — policy.Finding.Record cannot produce one —
// which is what keeps the design true of every path into this table.
func (s *Store) RecordFinding(ctx context.Context, f model.Finding) error {
	if f.ID == "" {
		f.ID = model.NewID()
	}
	if f.CreatedAt.IsZero() {
		f.CreatedAt = s.now()
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) error { return insertFinding(tx, f) })
}

// insertFinding writes one redacted finding.
func insertFinding(tx *sql.Tx, f model.Finding) error {
	if err := f.Validate(); err != nil {
		return err
	}
	if _, err := tx.Exec(`INSERT INTO findings
		(id,channel_id,message_id,job_id,attempt_id,category,rule,confidence,
		 disposition,location,redacted_snippet,created_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`,
		f.ID, f.ChannelID, nullString(f.MessageID), nullString(f.JobID), nullString(f.AttemptID),
		f.Category, f.Rule, f.Confidence, f.Disposition, f.Location,
		f.RedactedSnippet, formatTime(f.CreatedAt)); err != nil {
		return fmt.Errorf("%w: record finding: %w", ErrConflict, err)
	}
	return nil
}

// RejectionRequest records content the pre-persistence gate refused.
//
// It carries no readable field derived from the refused content. The input is
// intentionally unrecoverable, and a request struct with nowhere to put
// it is the strongest form of that guarantee.
//
// What it does carry is a one-way fingerprint of the request that was refused,
// which is the only thing that can tell two refusals apart. The redacted
// findings cannot: two different credentials of one format redact identically,
// and comparing findings therefore answered a different request with an earlier
// result.
type RejectionRequest struct {
	ChannelID model.ID
	// Operation is the store operation whose idempotency key this refusal
	// consumes. It must be the operation the accepted request would have used,
	// or one key would buy both a refusal and a write.
	Operation string
	// RequestFingerprint is Fingerprint over the complete normalized request
	// that was refused. Required: a rejection with no identity would replay for
	// any other rejection of the same shape.
	RequestFingerprint string
	// Reason is the redacted explanation returned to the caller, replayed
	// verbatim on a retry.
	Reason   string
	Findings []FindingRequest
	Key      model.IdempotencyKey
}

// RejectionResult is the recorded refusal.
type RejectionResult struct {
	Reason string
	// Findings are the redacted findings, with the IDs the store minted.
	Findings []model.Finding
}

// RecordRejection stores the findings behind a refusal under the refused
// operation's idempotency key.
//
// This is the rejected-human-input case: the content was refused before
// sequence allocation, so there is nothing for the finding to point at, and the
// input itself is intentionally unrecoverable. The finding is still worth
// keeping — an operator needs to be able to see that a post was refused and why,
// and "why" is the only part that may survive.
//
// Writing it *is* a durable mutation, so it goes through the same record every
// other durable mutation uses. Recording findings outside the key was an earlier review
// an earlier review: the route promised durable replay and the retry of a rejected message
// minted a second finding, which is the duplicate-work failure scenario 18
// exists to forbid. Sharing the operation name with the accepted path is what
// makes the key spent either way — a corrected retry under the same key is
// refused as a reuse instead of being written a second time.
func (s *Store) RecordRejection(ctx context.Context, req RejectionRequest) (RejectionResult, bool, error) {
	if req.Operation == "" {
		return RejectionResult{}, false, fmt.Errorf(
			"%w: a rejection must name the operation whose key it consumes", ErrStore)
	}
	if req.Key != "" && req.RequestFingerprint == "" {
		// Refusing here rather than recording an identity-less rejection: the
		// row would replay for every later refusal presented under the key,
		// which is the failure an earlier review reported.
		return RejectionResult{}, false, fmt.Errorf(
			"%w: a keyed rejection must fingerprint the request it refused", ErrStore)
	}
	return idempotent(ctx, s, req.Operation, req.Key, req, func(tx *sql.Tx) (RejectionResult, error) {
		if _, err := lockChannel(tx, req.ChannelID); err != nil {
			return RejectionResult{}, err
		}
		now := s.now()
		out := RejectionResult{Reason: req.Reason}
		for _, r := range req.Findings {
			f := model.Finding{
				ID:              model.NewID(),
				ChannelID:       req.ChannelID,
				Category:        r.Category,
				Rule:            r.Rule,
				Confidence:      r.Confidence,
				Disposition:     r.Disposition,
				Location:        r.Location,
				RedactedSnippet: r.RedactedSnippet,
				CreatedAt:       now,
			}
			if err := insertFinding(tx, f); err != nil {
				return RejectionResult{}, err
			}
			out.Findings = append(out.Findings, f)
		}
		return out, nil
	})
}

// Findings returns a channel's findings, newest first.
func (s *Store) Findings(ctx context.Context, channelID model.ID, limit int) ([]model.Finding, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT id,channel_id,message_id,job_id,attempt_id,category,rule,confidence,
		        disposition,location,redacted_snippet,created_at
		 FROM findings WHERE channel_id = ? ORDER BY created_at DESC, id DESC LIMIT ?`,
		channelID, limit)
	if err != nil {
		return nil, fmt.Errorf("%w: list findings: %w", ErrStore, err)
	}
	defer rows.Close()

	var out []model.Finding
	for rows.Next() {
		var (
			f                          model.Finding
			messageID, jobID, attempts sql.NullString
			createdAt                  string
		)
		if err := rows.Scan(&f.ID, &f.ChannelID, &messageID, &jobID, &attempts,
			&f.Category, &f.Rule, &f.Confidence, &f.Disposition, &f.Location,
			&f.RedactedSnippet, &createdAt); err != nil {
			return nil, fmt.Errorf("%w: scan finding: %w", ErrStore, err)
		}
		f.MessageID = scanString[model.ID](messageID)
		f.JobID = scanString[model.ID](jobID)
		f.AttemptID = scanString[model.ID](attempts)
		if f.CreatedAt, err = parseTime(createdAt); err != nil {
			return nil, err
		}
		out = append(out, f)
	}
	return out, rows.Err()
}

// appendSystemMessage appends one coordinator-authored channel event inside the
// caller's transaction.
//
// the design makes messages the channel's ordered event log, so a mode change, a
// pause, or an ACL edit is visible in the same stream as the conversation it
// affects rather than in a parallel log that could reorder against it. That is
// also why these operations do not write a separate audit record: this *is* the
// audit record, and one with a channel sequence number.
func (s *Store) appendSystemMessage(tx *sql.Tx, channelID model.ID, body string) (model.Message, error) {
	res, err := s.appendMessageTx(tx, AppendMessageRequest{
		ChannelID:  channelID,
		Kind:       model.MessageSystemEvent,
		AuthorType: model.AuthorSystem,
		Body:       body,
	})
	if err != nil {
		return model.Message{}, err
	}
	return res.Message, nil
}

func orDefault[T ~string](v, fallback T) T {
	if v == "" {
		return fallback
	}
	return v
}

const messageColumns = `id,channel_id,seq,kind,origin,author_type,author_id,body,
	parent_message_id,chain_id,request_key,withheld_finding_id,legacy_json,created_at`

func scanMessage(row interface{ Scan(...any) error }) (model.Message, error) {
	var (
		m                                          model.Message
		authorID, parent, chain, key, finding, leg sql.NullString
		createdAt                                  string
	)
	err := row.Scan(&m.ID, &m.ChannelID, &m.Seq, &m.Kind, &m.Origin, &m.AuthorType,
		&authorID, &m.Body, &parent, &chain, &key, &finding, &leg, &createdAt)
	if err != nil {
		return model.Message{}, err
	}
	m.AuthorID = scanString[model.ID](authorID)
	m.ParentMessageID = scanString[model.ID](parent)
	m.ChainID = scanString[model.ID](chain)
	m.RequestKey = scanString[model.IdempotencyKey](key)
	m.WithheldFindingID = scanString[model.ID](finding)
	m.LegacyJSON = scanString[string](leg)
	if m.CreatedAt, err = parseTime(createdAt); err != nil {
		return model.Message{}, err
	}
	return m, nil
}

// History returns a channel's messages in sequence order.
//
// Pagination is keyset on the channel sequence rather than an offset, because
// the sequence is the only ordering authority and an offset would shift as
// new messages arrive.
func (s *Store) History(ctx context.Context, channelID model.ID, beforeSeq int64, limit int) ([]model.Message, error) {
	if limit <= 0 {
		limit = 50
	}
	query := `SELECT ` + messageColumns + ` FROM messages WHERE channel_id = ?`
	args := []any{channelID}
	if beforeSeq > 0 {
		query += ` AND seq < ?`
		args = append(args, beforeSeq)
	}
	query += ` ORDER BY seq DESC LIMIT ?`
	args = append(args, limit)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("%w: read history: %w", ErrStore, err)
	}
	defer rows.Close()

	var out []model.Message
	for rows.Next() {
		m, err := scanMessage(rows)
		if err != nil {
			return nil, fmt.Errorf("%w: scan message: %w", ErrStore, err)
		}
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// Return oldest-first; the DESC ordering above exists only to make the
	// LIMIT take the newest page.
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return out, nil
}

// MessagesSince returns a channel's messages after a sequence, oldest first.
//
// It is History's forward-reading twin, used by the event stream rather than
// by paging backwards through the past. The comparison is strictly
// greater-than because a watcher reconnects on the sequence it last saw, and
// replaying that message would duplicate it in the stream.
//
// The channel sequence is the durable stream position: it is allocated inside
// the append transaction, so a sequence a client has seen can never later
// belong to a different message, and a reader that resumes from it cannot skip
// one.
func (s *Store) MessagesSince(ctx context.Context, channelID model.ID, afterSeq int64, limit int) ([]model.Message, error) {
	if limit <= 0 {
		limit = 200
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+messageColumns+` FROM messages
		 WHERE channel_id = ? AND seq > ? ORDER BY seq LIMIT ?`,
		channelID, afterSeq, limit)
	if err != nil {
		return nil, fmt.Errorf("%w: read channel events: %w", ErrStore, err)
	}
	defer rows.Close()

	var out []model.Message
	for rows.Next() {
		m, err := scanMessage(rows)
		if err != nil {
			return nil, fmt.Errorf("%w: scan message: %w", ErrStore, err)
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// Message returns one message by ID.
func (s *Store) Message(ctx context.Context, id model.ID) (model.Message, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+messageColumns+` FROM messages WHERE id = ?`, id)
	m, err := scanMessage(row)
	if errors.Is(err, sql.ErrNoRows) {
		return model.Message{}, fmt.Errorf("%w: message %s", ErrNotFound, id)
	}
	if err != nil {
		return model.Message{}, fmt.Errorf("%w: read message: %w", ErrStore, err)
	}
	return m, nil
}

// Mentions returns the mentions attached to a message.
const mentionColumns = `id,message_id,channel_id,target_role,task,
	requested_priority,effective_priority,resolution,resolution_detail,job_id,created_at`

func scanMention(row interface{ Scan(...any) error }) (model.Mention, error) {
	var (
		m         model.Mention
		jobID     sql.NullString
		createdAt string
	)
	if err := row.Scan(&m.ID, &m.MessageID, &m.ChannelID, &m.TargetRole, &m.Task,
		&m.RequestedPriority, &m.EffectivePriority, &m.Resolution,
		&m.ResolutionDetail, &jobID, &createdAt); err != nil {
		return model.Mention{}, err
	}
	m.JobID = scanString[model.ID](jobID)
	var err error
	if m.CreatedAt, err = parseTime(createdAt); err != nil {
		return model.Mention{}, err
	}
	return m, nil
}

func (s *Store) Mentions(ctx context.Context, messageID model.ID) ([]model.Mention, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+mentionColumns+` FROM mentions WHERE message_id = ? ORDER BY created_at, id`,
		messageID)
	if err != nil {
		return nil, fmt.Errorf("%w: list mentions: %w", ErrStore, err)
	}
	defer rows.Close()

	var out []model.Mention
	for rows.Next() {
		m, err := scanMention(rows)
		if err != nil {
			return nil, fmt.Errorf("%w: scan mention: %w", ErrStore, err)
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// MentionForJob returns the mention that created a job.
//
// The scheduler needs it to build a turn: the mention holds the task text and
// names the triggering message, and neither is reachable from the job alone.
// Reading it back rather than carrying it on the job is deliberate — the design makes
// the mention the routing record, and duplicating its task onto the job would
// create a second copy that could disagree with it.
//
// A system job has no mention and reports ErrNotFound, which callers must
// distinguish rather than treat as a missing row.
func (s *Store) MentionForJob(ctx context.Context, jobID model.ID) (model.Mention, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT `+mentionColumns+` FROM mentions WHERE job_id = ?`, jobID)
	m, err := scanMention(row)
	if errors.Is(err, sql.ErrNoRows) {
		return model.Mention{}, fmt.Errorf("%w: no mention created job %s", ErrNotFound, jobID)
	}
	if err != nil {
		return model.Mention{}, fmt.Errorf("%w: read mention for job: %w", ErrStore, err)
	}
	return m, nil
}

// chainInTx reads a work chain inside a transaction.
//
// Reading it rather than the single job_count column matters for the caller
// that reserves a slot: the channel a chain belongs to has to be checked
// against the binding's, or coordinator work could be charged to another
// project's budget.
func chainInTx(tx *sql.Tx, id model.ID) (model.Chain, error) {
	var (
		c         model.Chain
		createdAt string
	)
	err := tx.QueryRow(
		`SELECT id,channel_id,root_message_id,job_count,state,created_at FROM chains WHERE id = ?`, id,
	).Scan(&c.ID, &c.ChannelID, &c.RootMessageID, &c.JobCount, &c.State, &createdAt)
	if errors.Is(err, sql.ErrNoRows) {
		return model.Chain{}, fmt.Errorf("%w: chain %s", ErrNotFound, id)
	}
	if err != nil {
		return model.Chain{}, fmt.Errorf("%w: read chain: %w", ErrStore, err)
	}
	if c.CreatedAt, err = parseTime(createdAt); err != nil {
		return model.Chain{}, err
	}
	return c, nil
}

// Chain returns one work chain.
func (s *Store) Chain(ctx context.Context, id model.ID) (model.Chain, error) {
	var (
		c         model.Chain
		createdAt string
	)
	err := s.db.QueryRowContext(ctx,
		`SELECT id,channel_id,root_message_id,job_count,state,created_at FROM chains WHERE id = ?`, id,
	).Scan(&c.ID, &c.ChannelID, &c.RootMessageID, &c.JobCount, &c.State, &createdAt)
	if errors.Is(err, sql.ErrNoRows) {
		return model.Chain{}, fmt.Errorf("%w: chain %s", ErrNotFound, id)
	}
	if err != nil {
		return model.Chain{}, fmt.Errorf("%w: read chain: %w", ErrStore, err)
	}
	if c.CreatedAt, err = parseTime(createdAt); err != nil {
		return model.Chain{}, err
	}
	return c, nil
}

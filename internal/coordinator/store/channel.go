package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// CreateChannelRequest describes a new channel.
type CreateChannelRequest struct {
	Name model.Name
	// Root must already be canonical: absolute with symlinks evaluated. The
	// store enforces uniqueness, not canonicalization, because resolving a
	// path is a filesystem concern that belongs to the caller that owns the
	// working directory.
	Root         string
	DispatchMode model.DispatchMode
	Limits       model.Limits
	Key          model.IdempotencyKey
}

// CreateChannel registers a channel bound to one canonical project root.
//
// Phase 1 permits one channel per root and one root per channel. Both
// halves are UNIQUE columns, so a duplicate registration is refused by the
// database rather than by a check-then-insert that could race.
func (s *Store) CreateChannel(ctx context.Context, req CreateChannelRequest) (model.Channel, bool, error) {
	return idempotent(ctx, s, "channel.create", req.Key, req, func(tx *sql.Tx) (model.Channel, error) {
		if _, err := model.ParseName("channel name", req.Name.String()); err != nil {
			return model.Channel{}, err
		}
		if req.Root == "" {
			return model.Channel{}, fmt.Errorf("%w: channel root must not be empty", model.ErrInvalidRecord)
		}
		mode := req.DispatchMode
		if mode == "" {
			// Manual is the safe default: an unconfigured channel must not
			// dispatch agent-originated work without an owner decision.
			mode = model.DispatchManual
		}
		limits := req.Limits
		if limits == (model.Limits{}) {
			limits = model.DefaultLimits()
		}

		now := s.now()
		ch := model.Channel{
			ID:           model.NewID(),
			Name:         req.Name,
			Root:         req.Root,
			DispatchMode: mode,
			Lifecycle:    model.ChannelActive,
			Limits:       limits,
			NextSeq:      1,
			CreatedAt:    now,
			UpdatedAt:    now,
		}
		if err := ch.Validate(); err != nil {
			return model.Channel{}, err
		}

		_, err := tx.Exec(`INSERT INTO channels
			(id,name,root,dispatch_mode,lifecycle,max_handoff_depth,max_jobs_per_chain,
			 max_queued_per_binding,max_message_bytes,max_context_bytes,
			 hourly_turn_budget,hourly_token_budget,next_seq,created_at,updated_at)
			VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
			ch.ID, ch.Name.String(), ch.Root, ch.DispatchMode, ch.Lifecycle,
			limits.MaxHandoffDepth, limits.MaxJobsPerChain, limits.MaxQueuedPerBinding,
			limits.MaxMessageBytes, limits.MaxContextBytes,
			limits.HourlyTurnBudget, limits.HourlyTokenBudget,
			ch.NextSeq, formatTime(now), formatTime(now))
		if err != nil {
			return model.Channel{}, fmt.Errorf("%w: create channel %q: %w", ErrConflict, req.Name, err)
		}
		return ch, nil
	})
}

const channelColumns = `id,name,root,dispatch_mode,lifecycle,max_handoff_depth,
	max_jobs_per_chain,max_queued_per_binding,max_message_bytes,max_context_bytes,
	hourly_turn_budget,hourly_token_budget,next_seq,created_at,updated_at`

func scanChannel(row interface{ Scan(...any) error }) (model.Channel, error) {
	var (
		ch                 model.Channel
		createdAt, updated string
	)
	err := row.Scan(&ch.ID, &ch.Name, &ch.Root, &ch.DispatchMode, &ch.Lifecycle,
		&ch.Limits.MaxHandoffDepth, &ch.Limits.MaxJobsPerChain, &ch.Limits.MaxQueuedPerBinding,
		&ch.Limits.MaxMessageBytes, &ch.Limits.MaxContextBytes,
		&ch.Limits.HourlyTurnBudget, &ch.Limits.HourlyTokenBudget,
		&ch.NextSeq, &createdAt, &updated)
	if err != nil {
		return model.Channel{}, err
	}
	if ch.CreatedAt, err = parseTime(createdAt); err != nil {
		return model.Channel{}, err
	}
	if ch.UpdatedAt, err = parseTime(updated); err != nil {
		return model.Channel{}, err
	}
	return ch, nil
}

// Channel returns a channel by ID.
func (s *Store) Channel(ctx context.Context, id model.ID) (model.Channel, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+channelColumns+` FROM channels WHERE id = ?`, id)
	ch, err := scanChannel(row)
	if errors.Is(err, sql.ErrNoRows) {
		return model.Channel{}, fmt.Errorf("%w: channel %s", ErrNotFound, id)
	}
	if err != nil {
		return model.Channel{}, fmt.Errorf("%w: read channel: %w", ErrStore, err)
	}
	return ch, nil
}

// ChannelByName returns a channel by its name.
func (s *Store) ChannelByName(ctx context.Context, name model.Name) (model.Channel, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+channelColumns+` FROM channels WHERE name = ?`, name.String())
	ch, err := scanChannel(row)
	if errors.Is(err, sql.ErrNoRows) {
		return model.Channel{}, fmt.Errorf("%w: channel %q", ErrNotFound, name)
	}
	if err != nil {
		return model.Channel{}, fmt.Errorf("%w: read channel: %w", ErrStore, err)
	}
	return ch, nil
}

// ListChannels returns every channel ordered by name.
func (s *Store) ListChannels(ctx context.Context) ([]model.Channel, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+channelColumns+` FROM channels ORDER BY name`)
	if err != nil {
		return nil, fmt.Errorf("%w: list channels: %w", ErrStore, err)
	}
	defer rows.Close()

	var out []model.Channel
	for rows.Next() {
		ch, err := scanChannel(rows)
		if err != nil {
			return nil, fmt.Errorf("%w: scan channel: %w", ErrStore, err)
		}
		out = append(out, ch)
	}
	return out, rows.Err()
}

// SetDispatchModeResult reports what a mode change did.
type SetDispatchModeResult struct {
	Channel model.Channel
	// HeldJobs are the agent-originated jobs moved from queued to
	// awaiting_approval by switching auto off.
	HeldJobs []model.ID
	// Event is the visible system message this change appended. It is
	// empty when the mode was already what was asked for.
	Event model.Message
}

// SetDispatchMode changes a channel's dispatch mode and holds eligible queued
// work in the same transaction.
//
// the design: switching auto off moves queued-but-not-started agent-originated jobs
// to awaiting_approval, while owner-originated jobs stay queued and a running
// turn is allowed to finish. Doing the mode change and the hold in one
// transaction is what prevents the window in which the mode already says
// manual but agent work is still dispatchable.
//
// Turning auto on deliberately does not release existing approval-waiting
// jobs: the design requires the owner to approve them explicitly.
func (s *Store) SetDispatchMode(
	ctx context.Context, channelID model.ID, mode model.DispatchMode, key model.IdempotencyKey,
) (SetDispatchModeResult, bool, error) {
	request := struct {
		ChannelID model.ID           `json:"channel_id"`
		Mode      model.DispatchMode `json:"mode"`
	}{channelID, mode}
	return idempotent(ctx, s, "channel.dispatch_mode", key, request, func(tx *sql.Tx) (SetDispatchModeResult, error) {
		if !mode.Valid() {
			return SetDispatchModeResult{}, fmt.Errorf("%w: dispatch mode %q", model.ErrInvalidEnum, mode)
		}
		ch, err := lockChannel(tx, channelID)
		if err != nil {
			return SetDispatchModeResult{}, err
		}
		// Setting the mode it already has is not an error — a script that
		// asserts `auto on` should be runnable twice — but it is not a change,
		// so it must not append an event claiming one happened.
		if ch.DispatchMode == mode {
			return SetDispatchModeResult{Channel: ch}, nil
		}

		now := s.now()
		if _, err := tx.Exec(`UPDATE channels SET dispatch_mode = ?, updated_at = ? WHERE id = ?`,
			mode, formatTime(now), channelID); err != nil {
			return SetDispatchModeResult{}, fmt.Errorf("%w: set dispatch mode: %w", ErrStore, err)
		}
		ch.DispatchMode = mode
		ch.UpdatedAt = now

		res := SetDispatchModeResult{Channel: ch}
		if mode == model.DispatchManual {
			var err error
			if res.HeldJobs, err = holdQueuedAgentJobs(tx, s.now(), channelID); err != nil {
				return SetDispatchModeResult{}, err
			}
		}

		// the design: every change emits a visible system message. It is appended
		// after the holds so the event a reader sees can state how much work it
		// caught, which is the number they need to decide whether to approve.
		body := fmt.Sprintf("dispatch mode set to %s", mode)
		if n := len(res.HeldJobs); n > 0 {
			body = fmt.Sprintf("%s; %d queued agent %s held for approval",
				body, n, plural(n, "job", "jobs"))
		}
		res.Event, err = s.appendSystemMessage(tx, channelID, body)
		if err != nil {
			return SetDispatchModeResult{}, err
		}
		return res, nil
	})
}

// holdQueuedAgentJobs moves queued agent-originated work to awaiting_approval
// when a channel switches to manual.
//
// Only agent-originated work is held. A job whose originating message was
// written by the owner is already an explicit dispatch decision, and
// system jobs are owner-authority coordinator work (the design and review round 2
// note N2).
func holdQueuedAgentJobs(tx *sql.Tx, now time.Time, channelID model.ID) ([]model.ID, error) {
	rows, err := tx.Query(`
		SELECT j.id, j.state FROM jobs j
		  JOIN mentions mn ON mn.id = j.origin_mention_id
		  JOIN messages m  ON m.id = mn.message_id
		WHERE j.channel_id = ? AND j.state = 'queued'
		  AND j.kind = 'mention' AND m.author_type = 'agent'
		ORDER BY j.queue_seq`, channelID)
	if err != nil {
		return nil, fmt.Errorf("%w: find queued agent jobs: %w", ErrStore, err)
	}
	type held struct {
		id   model.ID
		from model.JobState
	}
	var candidates []held
	for rows.Next() {
		var h held
		if err := rows.Scan(&h.id, &h.from); err != nil {
			rows.Close()
			return nil, fmt.Errorf("%w: scan queued job: %w", ErrStore, err)
		}
		candidates = append(candidates, h)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%w: read queued jobs: %w", ErrStore, err)
	}

	var out []model.ID
	for _, c := range candidates {
		if err := transitionJob(tx, now, transitionRequest{
			JobID:     c.id,
			From:      c.from,
			To:        model.JobAwaitingApproval,
			ActorType: model.AuthorHuman,
			Reason:    "held by dispatch mode change to manual",
		}); err != nil {
			return nil, err
		}
		out = append(out, c.id)
	}
	return out, nil
}

func plural(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}

// SetChannelLifecycle pauses or resumes a channel.
//
// Pausing prevents all new starts without cancelling running work, so
// unlike a mode change it moves no job: the scheduler simply refuses to start
// anything while the channel is paused.
func (s *Store) SetChannelLifecycle(
	ctx context.Context, channelID model.ID, lifecycle model.ChannelLifecycle, key model.IdempotencyKey,
) (model.Channel, bool, error) {
	request := struct {
		ChannelID model.ID               `json:"channel_id"`
		Lifecycle model.ChannelLifecycle `json:"lifecycle"`
	}{channelID, lifecycle}
	return idempotent(ctx, s, "channel.lifecycle", key, request, func(tx *sql.Tx) (model.Channel, error) {
		if !lifecycle.Valid() {
			return model.Channel{}, fmt.Errorf("%w: channel lifecycle %q", model.ErrInvalidEnum, lifecycle)
		}
		ch, err := lockChannel(tx, channelID)
		if err != nil {
			return model.Channel{}, err
		}
		if ch.Lifecycle == lifecycle {
			return ch, nil
		}
		now := s.now()
		if _, err := tx.Exec(`UPDATE channels SET lifecycle = ?, updated_at = ? WHERE id = ?`,
			lifecycle, formatTime(now), channelID); err != nil {
			return model.Channel{}, fmt.Errorf("%w: set lifecycle: %w", ErrStore, err)
		}
		ch.Lifecycle = lifecycle
		ch.UpdatedAt = now

		// the design requires the change to be visible. A pause is the one channel
		// state where nothing appears to happen — no job moves, no error is
		// raised, work simply stops starting — so the event is the only thing
		// that distinguishes a paused channel from an idle one.
		body := "channel paused: no new work will start"
		if lifecycle == model.ChannelActive {
			body = "channel resumed"
		}
		if _, err := s.appendSystemMessage(tx, channelID, body); err != nil {
			return model.Channel{}, err
		}
		return ch, nil
	})
}

// lockChannel reads a channel inside a transaction.
//
// SQLite has no SELECT ... FOR UPDATE, and it does not need one here: the pool
// holds a single connection and a write transaction takes the database write
// lock, so a row read inside a write transaction cannot change underneath it.
func lockChannel(tx *sql.Tx, id model.ID) (model.Channel, error) {
	row := tx.QueryRow(`SELECT `+channelColumns+` FROM channels WHERE id = ?`, id)
	ch, err := scanChannel(row)
	if errors.Is(err, sql.ErrNoRows) {
		return model.Channel{}, fmt.Errorf("%w: channel %s", ErrNotFound, id)
	}
	if err != nil {
		return model.Channel{}, fmt.Errorf("%w: read channel: %w", ErrStore, err)
	}
	return ch, nil
}

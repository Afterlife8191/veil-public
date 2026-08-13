package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// CreateBindingRequest describes a new channel-local role binding and its
// first configuration revision.
type CreateBindingRequest struct {
	ChannelID  model.ID
	Role       model.Name
	Provider   model.Provider
	Executable string
	Transport  model.Transport
	// Confinement defaults to provider-policy. os-enforced is recorded only
	// after every live deny probe passes, so it is never the default.
	Confinement model.ConfinementLabel
	Config      ConfigRevisionFields
	Key         model.IdempotencyKey
}

// ConfigRevisionFields are the versioned, binding-scoped settings of the design.
type ConfigRevisionFields struct {
	// Model and Effort are opaque provider strings. Unset means the provider
	// CLI's own default and adds no flag.
	Model                model.ConfigValue
	Effort               model.ConfigValue
	Profile              model.PermissionProfile
	ToolsJSON            string
	MCPJSON              string
	InstructionsSnapshot string
	InstructionsDigest   string
	InstructionsSource   string
	// ResetsSession marks a role-instruction change, which requires an
	// explicit provider session reset. Model and effort changes never set it:
	// recorded spike evidence shows both providers resume the same session
	// across a model change.
	ResetsSession bool
}

// CreateBinding registers a role binding with revision 1 already active.
//
// Phase 1 allows at most one enabled binding per role per channel,
// enforced by a partial unique index rather than a check-then-insert.
func (s *Store) CreateBinding(ctx context.Context, req CreateBindingRequest) (model.Binding, bool, error) {
	return idempotent(ctx, s, OpBindingCreate, req.Key, req, func(tx *sql.Tx) (model.Binding, error) {
		confinement := req.Confinement
		if confinement == "" {
			confinement = model.ConfinementProviderPolicy
		}
		transport := req.Transport
		if transport == "" {
			// Resumable is the conservative default. A warm label may only
			// appear for a version with passing warm-contract evidence.
			transport = model.TransportResumable
		}

		now := s.now()
		b := model.Binding{
			ID:          model.NewID(),
			ChannelID:   req.ChannelID,
			Role:        req.Role,
			Provider:    req.Provider,
			Executable:  req.Executable,
			WorkerState: model.WorkerInitialState,
			Transport:   transport,
			Confinement: confinement,
			Enabled:     true,
			CreatedAt:   now,
			UpdatedAt:   now,
		}
		if err := b.Validate(); err != nil {
			return model.Binding{}, err
		}

		if _, err := tx.Exec(`INSERT INTO bindings
			(id,channel_id,role,provider,executable,worker_state,transport,confinement,
			 enabled,created_at,updated_at)
			VALUES (?,?,?,?,?,?,?,?,1,?,?)`,
			b.ID, b.ChannelID, b.Role.String(), b.Provider, b.Executable,
			b.WorkerState, b.Transport, b.Confinement,
			formatTime(now), formatTime(now)); err != nil {
			return model.Binding{}, fmt.Errorf("%w: create binding %s/%s: %w",
				ErrConflict, req.ChannelID, req.Role, err)
		}

		rev, err := insertConfigRevision(tx, now, b.ID, 1, req.Config, true)
		if err != nil {
			return model.Binding{}, err
		}
		if _, err := tx.Exec(
			`UPDATE bindings SET effective_config_revision_id = ?, updated_at = ? WHERE id = ?`,
			rev.ID, formatTime(now), b.ID); err != nil {
			return model.Binding{}, fmt.Errorf("%w: set effective revision: %w", ErrStore, err)
		}
		b.EffectiveConfigRevision = rev.ID
		return b, nil
	})
}

// insertConfigRevision writes one immutable revision row.
func insertConfigRevision(
	tx *sql.Tx, now time.Time, bindingID model.ID,
	revision int64, f ConfigRevisionFields, activate bool,
) (model.BindingConfigRevision, error) {
	profile := f.Profile
	if profile == "" {
		// Observe is the least-privilege default; a binding that can write
		// must say so explicitly.
		profile = model.ProfileObserve
	}
	digest := f.InstructionsDigest
	if digest == "" {
		digest = emptyInstructionsDigest
	}

	stamp := formatTime(now)

	rev := model.BindingConfigRevision{
		ID:                   model.NewID(),
		BindingID:            bindingID,
		Revision:             revision,
		Model:                f.Model,
		Effort:               f.Effort,
		Profile:              profile,
		ToolsJSON:            f.ToolsJSON,
		MCPJSON:              f.MCPJSON,
		InstructionsSnapshot: f.InstructionsSnapshot,
		InstructionsDigest:   digest,
		InstructionsSource:   f.InstructionsSource,
		ResetsSession:        f.ResetsSession,
	}
	if err := rev.Validate(); err != nil {
		return model.BindingConfigRevision{}, err
	}

	var activatedAt any
	if activate {
		activatedAt = stamp
	}
	if _, err := tx.Exec(`INSERT INTO binding_config_revisions
		(id,binding_id,revision,model,effort,profile,tools_json,mcp_json,
		 instructions_snapshot,instructions_digest,instructions_source,
		 resets_session,created_at,activated_at)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		rev.ID, rev.BindingID, rev.Revision,
		nullString(rev.Model), nullString(rev.Effort), rev.Profile,
		rev.ToolsJSON, rev.MCPJSON, rev.InstructionsSnapshot,
		rev.InstructionsDigest, rev.InstructionsSource,
		boolToInt(rev.ResetsSession), stamp, activatedAt); err != nil {
		return model.BindingConfigRevision{}, fmt.Errorf("%w: insert config revision: %w", ErrConflict, err)
	}
	return rev, nil
}

// emptyInstructionsDigest is the SHA-256 of the empty string, used when a
// binding carries no role-instruction snapshot yet. A fixed real digest keeps
// the column's length constraint meaningful instead of special-casing it.
const emptyInstructionsDigest = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// SetConfigRevisionResult reports how a configuration change was applied.
type SetConfigRevisionResult struct {
	Revision model.BindingConfigRevision
	// Activated is false when a running attempt deferred activation.
	Activated bool
	// SupersededRevision is a previously pending revision this change
	// visibly replaced, if any.
	SupersededRevision model.ID
	// AffectedJobs are the not-yet-started jobs that received an audit event
	// linking this revision to their chain.
	AffectedJobs []model.ID
}

// SetBindingConfig creates a new immutable configuration revision and applies
// the design's activation rules.
//
// The rules this implements, all in one transaction:
//
// - If no attempt is running, the revision activates immediately and the
// worker restarts.
// - Otherwise it stays pending until the running attempt finishes, so that
// attempt keeps the revision it recorded at start and never observes a
// partial configuration (acceptance scenario 25).
// - If another change arrives while a revision is pending, the older
// pending revision is visibly superseded and only the newest will
// activate.
// - Every not-yet-started job receives an audit event linking the revision
// to its chain, so an operator can see why a queued job's configuration
// changed after it was created.
func (s *Store) SetBindingConfig(
	ctx context.Context, bindingID model.ID, f ConfigRevisionFields, key model.IdempotencyKey,
) (SetConfigRevisionResult, bool, error) {
	request := struct {
		BindingID model.ID             `json:"binding_id"`
		Fields    ConfigRevisionFields `json:"fields"`
	}{bindingID, f}
	return idempotent(ctx, s, OpBindingSetConfig, key, request, func(tx *sql.Tx) (SetConfigRevisionResult, error) {
		if _, err := bindingInTx(tx, bindingID); err != nil {
			return SetConfigRevisionResult{}, err
		}

		now := s.now()
		ts := formatTime(now)
		var res SetConfigRevisionResult

		// Supersede any live pending revision first. The partial unique index
		// permits only one, so this both satisfies the constraint and records
		// the design's "visibly supersedes" requirement.
		var pendingID model.ID
		perr := tx.QueryRow(`SELECT id FROM binding_config_revisions
			WHERE binding_id = ? AND activated_at IS NULL AND superseded_at IS NULL`,
			bindingID).Scan(&pendingID)
		switch {
		case perr == nil:
			if _, err := tx.Exec(
				`UPDATE binding_config_revisions SET superseded_at = ? WHERE id = ?`,
				ts, pendingID); err != nil {
				return SetConfigRevisionResult{}, fmt.Errorf("%w: supersede pending revision: %w", ErrStore, err)
			}
			res.SupersededRevision = pendingID
		case errors.Is(perr, sql.ErrNoRows):
		default:
			return SetConfigRevisionResult{}, fmt.Errorf("%w: read pending revision: %w", ErrStore, perr)
		}

		var maxRev int64
		if err := tx.QueryRow(
			`SELECT COALESCE(MAX(revision), 0) FROM binding_config_revisions WHERE binding_id = ?`,
			bindingID).Scan(&maxRev); err != nil {
			return SetConfigRevisionResult{}, fmt.Errorf("%w: read revision counter: %w", ErrStore, err)
		}

		// An attempt in flight defers activation.
		var running int
		if err := tx.QueryRow(`
			SELECT COUNT(*) FROM job_attempts a JOIN jobs j ON j.id = a.job_id
			WHERE j.binding_id = ? AND a.state IN ('starting','running')`,
			bindingID).Scan(&running); err != nil {
			return SetConfigRevisionResult{}, fmt.Errorf("%w: check running attempts: %w", ErrStore, err)
		}
		activate := running == 0

		rev, err := insertConfigRevision(tx, now, bindingID, maxRev+1, f, activate)
		if err != nil {
			return SetConfigRevisionResult{}, err
		}
		res.Revision = rev
		res.Activated = activate

		if activate {
			if _, err := tx.Exec(`UPDATE bindings
				SET effective_config_revision_id = ?, pending_config_revision_id = NULL, updated_at = ?
				WHERE id = ?`, rev.ID, ts, bindingID); err != nil {
				return SetConfigRevisionResult{}, fmt.Errorf("%w: activate revision: %w", ErrStore, err)
			}
			// A role-instruction change requires an explicit session reset, so
			// stale instructions cannot survive in conversation history.
			if f.ResetsSession {
				if _, err := tx.Exec(
					`UPDATE bindings SET provider_session_id = NULL, updated_at = ? WHERE id = ?`,
					ts, bindingID); err != nil {
					return SetConfigRevisionResult{}, fmt.Errorf("%w: reset session: %w", ErrStore, err)
				}
			}
		} else {
			if _, err := tx.Exec(
				`UPDATE bindings SET pending_config_revision_id = ?, updated_at = ? WHERE id = ?`,
				rev.ID, ts, bindingID); err != nil {
				return SetConfigRevisionResult{}, fmt.Errorf("%w: record pending revision: %w", ErrStore, err)
			}
		}
		affected, err := auditAffectedJobs(tx, ts, bindingID, rev)
		if err != nil {
			return SetConfigRevisionResult{}, err
		}
		res.AffectedJobs = affected
		return res, nil
	})
}

// auditAffectedJobs links a configuration revision to every not-yet-started
// job of a binding, so an operator can see why a queued job's configuration
// changed after it was created.
func auditAffectedJobs(
	tx *sql.Tx, ts string, bindingID model.ID, rev model.BindingConfigRevision,
) ([]model.ID, error) {
	rows, err := tx.Query(`SELECT id, chain_id FROM jobs
		WHERE binding_id = ? AND state IN ('queued','awaiting_approval','quarantined')
		ORDER BY created_at`, bindingID)
	if err != nil {
		return nil, fmt.Errorf("%w: find affected jobs: %w", ErrStore, err)
	}
	type affected struct{ id, chain model.ID }
	var list []affected
	for rows.Next() {
		var a affected
		if err := rows.Scan(&a.id, &a.chain); err != nil {
			rows.Close()
			return nil, fmt.Errorf("%w: scan affected job: %w", ErrStore, err)
		}
		list = append(list, a)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("%w: read affected jobs: %w", ErrStore, err)
	}

	out := make([]model.ID, 0, len(list))
	for _, a := range list {
		detail := fmt.Sprintf(
			`{"config_revision_id":%q,"revision":%d,"chain_id":%q,"resets_session":%t}`,
			rev.ID, rev.Revision, a.chain, rev.ResetsSession)
		if err := appendJobEvent(tx, ts, model.JobEvent{
			JobID:      a.id,
			Kind:       model.JobEventConfigRevision,
			ActorType:  model.AuthorHuman,
			Reason:     "binding configuration revision created",
			DetailJSON: detail,
		}); err != nil {
			return nil, err
		}
		out = append(out, a.id)
	}
	return out, nil
}

// ActivatePendingConfig promotes a binding's pending revision once its
// running attempt has finished.
func (s *Store) ActivatePendingConfig(ctx context.Context, bindingID model.ID) (model.BindingConfigRevision, bool, error) {
	var (
		rev       model.BindingConfigRevision
		activated bool
	)
	err := inTx(ctx, s.db, func(tx *sql.Tx) error {
		b, err := bindingInTx(tx, bindingID)
		if err != nil {
			return err
		}
		if b.PendingConfigRevision == "" {
			return nil
		}
		var running int
		if err := tx.QueryRow(`
			SELECT COUNT(*) FROM job_attempts a JOIN jobs j ON j.id = a.job_id
			WHERE j.binding_id = ? AND a.state IN ('starting','running')`,
			bindingID).Scan(&running); err != nil {
			return fmt.Errorf("%w: check running attempts: %w", ErrStore, err)
		}
		if running > 0 {
			// Still busy; the attempt keeps the revision it recorded.
			return nil
		}

		ts := formatTime(s.now())
		if _, err := tx.Exec(
			`UPDATE binding_config_revisions SET activated_at = ? WHERE id = ? AND activated_at IS NULL`,
			ts, b.PendingConfigRevision); err != nil {
			return fmt.Errorf("%w: activate pending revision: %w", ErrStore, err)
		}
		if _, err := tx.Exec(`UPDATE bindings
			SET effective_config_revision_id = ?, pending_config_revision_id = NULL, updated_at = ?
			WHERE id = ?`, b.PendingConfigRevision, ts, bindingID); err != nil {
			return fmt.Errorf("%w: promote pending revision: %w", ErrStore, err)
		}

		r, err := configRevisionInTx(tx, b.PendingConfigRevision)
		if err != nil {
			return err
		}
		if r.ResetsSession {
			if _, err := tx.Exec(
				`UPDATE bindings SET provider_session_id = NULL, updated_at = ? WHERE id = ?`,
				ts, bindingID); err != nil {
				return fmt.Errorf("%w: reset session: %w", ErrStore, err)
			}
		}
		rev, activated = r, true
		return nil
	})
	return rev, activated, err
}

const bindingColumns = `id,channel_id,role,provider,executable,
	effective_config_revision_id,pending_config_revision_id,provider_session_id,
	worker_state,transport,confinement,enabled,created_at,updated_at`

func scanBinding(row interface{ Scan(...any) error }) (model.Binding, error) {
	var (
		b                        model.Binding
		effective, pending, sess sql.NullString
		enabled                  int
		createdAt, updated       string
	)
	err := row.Scan(&b.ID, &b.ChannelID, &b.Role, &b.Provider, &b.Executable,
		&effective, &pending, &sess, &b.WorkerState, &b.Transport, &b.Confinement,
		&enabled, &createdAt, &updated)
	if err != nil {
		return model.Binding{}, err
	}
	b.EffectiveConfigRevision = scanString[model.ID](effective)
	b.PendingConfigRevision = scanString[model.ID](pending)
	b.ProviderSessionID = scanString[model.ProviderSessionID](sess)
	b.Enabled = enabled == 1
	if b.CreatedAt, err = parseTime(createdAt); err != nil {
		return model.Binding{}, err
	}
	if b.UpdatedAt, err = parseTime(updated); err != nil {
		return model.Binding{}, err
	}
	return b, nil
}

// Binding returns a binding by ID.
func (s *Store) Binding(ctx context.Context, id model.ID) (model.Binding, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+bindingColumns+` FROM bindings WHERE id = ?`, id)
	b, err := scanBinding(row)
	if errors.Is(err, sql.ErrNoRows) {
		return model.Binding{}, fmt.Errorf("%w: binding %s", ErrNotFound, id)
	}
	if err != nil {
		return model.Binding{}, fmt.Errorf("%w: read binding: %w", ErrStore, err)
	}
	return b, nil
}

// EnabledBinding resolves a channel-local role to its single enabled binding.
//
// This is what makes @role deterministic. A role with no enabled
// binding returns ErrNotFound, which the policy layer turns into an
// unknown_role or disabled_binding resolution.
func (s *Store) EnabledBinding(ctx context.Context, channelID model.ID, role model.Name) (model.Binding, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT `+bindingColumns+` FROM bindings WHERE channel_id = ? AND role = ? AND enabled = 1`,
		channelID, role.String())
	b, err := scanBinding(row)
	if errors.Is(err, sql.ErrNoRows) {
		return model.Binding{}, fmt.Errorf("%w: enabled binding for role %q", ErrNotFound, role)
	}
	if err != nil {
		return model.Binding{}, fmt.Errorf("%w: read binding: %w", ErrStore, err)
	}
	return b, nil
}

// ListBindings returns a channel's bindings, enabled and disabled.
//
// Disabled rows are included deliberately. A mention of a disabled role is a
// different outcome from a mention of a role that never existed, so the
// policy layer needs both; and an operator listing agents needs to see that a
// binding exists before they can enable it.
func (s *Store) ListBindings(ctx context.Context, channelID model.ID) ([]model.Binding, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+bindingColumns+` FROM bindings WHERE channel_id = ?
		 ORDER BY enabled DESC, role, created_at`, channelID)
	if err != nil {
		return nil, fmt.Errorf("%w: list bindings: %w", ErrStore, err)
	}
	defer rows.Close()

	var out []model.Binding
	for rows.Next() {
		b, err := scanBinding(rows)
		if err != nil {
			return nil, fmt.Errorf("%w: scan binding: %w", ErrStore, err)
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

func bindingInTx(tx *sql.Tx, id model.ID) (model.Binding, error) {
	row := tx.QueryRow(`SELECT `+bindingColumns+` FROM bindings WHERE id = ?`, id)
	b, err := scanBinding(row)
	if errors.Is(err, sql.ErrNoRows) {
		return model.Binding{}, fmt.Errorf("%w: binding %s", ErrNotFound, id)
	}
	if err != nil {
		return model.Binding{}, fmt.Errorf("%w: read binding: %w", ErrStore, err)
	}
	return b, nil
}

const configRevisionColumns = `id,binding_id,revision,model,effort,profile,tools_json,mcp_json,
	instructions_snapshot,instructions_digest,instructions_source,resets_session,
	created_at,activated_at,superseded_at`

func configRevisionInTx(tx *sql.Tx, id model.ID) (model.BindingConfigRevision, error) {
	row := tx.QueryRow(`SELECT `+configRevisionColumns+` FROM binding_config_revisions WHERE id = ?`, id)
	r, err := scanConfigRevision(row)
	if errors.Is(err, sql.ErrNoRows) {
		return model.BindingConfigRevision{}, fmt.Errorf("%w: config revision %s", ErrNotFound, id)
	}
	if err != nil {
		return model.BindingConfigRevision{}, fmt.Errorf("%w: read config revision: %w", ErrStore, err)
	}
	return r, nil
}

func scanConfigRevision(row interface{ Scan(...any) error }) (model.BindingConfigRevision, error) {
	var (
		r                     model.BindingConfigRevision
		mdl, eff              sql.NullString
		activated, superseded sql.NullString
		resets                int
		createdAt             string
	)
	err := row.Scan(&r.ID, &r.BindingID, &r.Revision, &mdl, &eff, &r.Profile,
		&r.ToolsJSON, &r.MCPJSON, &r.InstructionsSnapshot, &r.InstructionsDigest,
		&r.InstructionsSource, &resets, &createdAt, &activated, &superseded)
	if err != nil {
		return model.BindingConfigRevision{}, err
	}
	r.Model = scanString[model.ConfigValue](mdl)
	r.Effort = scanString[model.ConfigValue](eff)
	r.ResetsSession = resets == 1
	if r.CreatedAt, err = parseTime(createdAt); err != nil {
		return model.BindingConfigRevision{}, err
	}
	if activated.Valid {
		if r.ActivatedAt, err = parseTime(activated.String); err != nil {
			return model.BindingConfigRevision{}, err
		}
	}
	if superseded.Valid {
		if r.SupersededAt, err = parseTime(superseded.String); err != nil {
			return model.BindingConfigRevision{}, err
		}
	}
	return r, nil
}

// ConfigRevision returns one revision by ID.
func (s *Store) ConfigRevision(ctx context.Context, id model.ID) (model.BindingConfigRevision, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+configRevisionColumns+
		` FROM binding_config_revisions WHERE id = ?`, id)
	r, err := scanConfigRevision(row)
	if errors.Is(err, sql.ErrNoRows) {
		return model.BindingConfigRevision{}, fmt.Errorf("%w: config revision %s", ErrNotFound, id)
	}
	if err != nil {
		return model.BindingConfigRevision{}, fmt.Errorf("%w: read config revision: %w", ErrStore, err)
	}
	return r, nil
}

// SetProviderSession records a binding's opaque provider session ID.
//
// The ID is validated before storage because it later becomes an element of a
// provider argument array; a value starting with a dash would be parsed as a
// flag. A session already owned by another binding is refused: the design
// makes the session exclusively the binding's, and sharing one would resume a
// second channel's conversation under this binding's role instructions.
func (s *Store) SetProviderSession(ctx context.Context, bindingID model.ID, session model.ProviderSessionID) error {
	return inTx(ctx, s.db, func(tx *sql.Tx) error {
		ts := formatTime(s.now())
		if session == "" {
			res, err := tx.Exec(`UPDATE bindings SET provider_session_id = NULL, updated_at = ? WHERE id = ?`,
				ts, bindingID)
			if err != nil {
				return fmt.Errorf("%w: clear provider session: %w", ErrStore, err)
			}
			if n, _ := res.RowsAffected(); n == 0 {
				return fmt.Errorf("%w: binding %s", ErrNotFound, bindingID)
			}
			return nil
		}
		if _, err := model.ParseProviderSessionID(session.String()); err != nil {
			return err
		}
		if _, err := bindingInTx(tx, bindingID); err != nil {
			return err
		}
		return setBindingSession(tx, ts, bindingID, session)
	})
}

// SetWorkerState applies a validated worker lifecycle transition.
func (s *Store) SetWorkerState(ctx context.Context, bindingID model.ID, to model.WorkerState) error {
	return inTx(ctx, s.db, func(tx *sql.Tx) error {
		b, err := bindingInTx(tx, bindingID)
		if err != nil {
			return err
		}
		if err := model.ValidateWorkerTransition(b.WorkerState, to); err != nil {
			return err
		}
		res, err := tx.Exec(
			`UPDATE bindings SET worker_state = ?, updated_at = ? WHERE id = ? AND worker_state = ?`,
			to, formatTime(s.now()), bindingID, b.WorkerState)
		if err != nil {
			return fmt.Errorf("%w: set worker state: %w", ErrStore, err)
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return fmt.Errorf("%w: binding %s is no longer in worker state %s", ErrConflict, bindingID, b.WorkerState)
		}
		return nil
	})
}

// SetBindingEnabled enables or disables a binding, and appends the visible
// system message the change deserves.
//
// It takes an idempotency key because it is a SQLite write, and the design makes
// every durable mutation replayable: the alternative is a route that mutates
// while refusing the header, which is the accept-and-ignore failure in reverse.
//
// Enabling is refused when another binding already holds the role. the design permits
// at most one enabled binding per role, and the partial unique index would
// refuse it anyway — but as a constraint violation rather than as an
// explanation of which binding is in the way.
func (s *Store) SetBindingEnabled(
	ctx context.Context, bindingID model.ID, enabled bool, key model.IdempotencyKey,
) (model.Binding, bool, error) {
	request := struct {
		BindingID model.ID `json:"binding_id"`
		Enabled   bool     `json:"enabled"`
	}{bindingID, enabled}
	return idempotent(ctx, s, "binding.enabled", key, request, func(tx *sql.Tx) (model.Binding, error) {
		b, err := bindingInTx(tx, bindingID)
		if err != nil {
			return model.Binding{}, err
		}
		if b.Enabled == enabled {
			return b, nil
		}
		if _, err := lockChannel(tx, b.ChannelID); err != nil {
			return model.Binding{}, err
		}
		if _, err := tx.Exec(`UPDATE bindings SET enabled = ?, updated_at = ? WHERE id = ?`,
			boolToInt(enabled), formatTime(s.now()), bindingID); err != nil {
			return model.Binding{}, fmt.Errorf("%w: set binding enabled: %w", ErrConflict, err)
		}
		verb := "disabled"
		if enabled {
			verb = "enabled"
		}
		if _, err := s.appendSystemMessage(tx, b.ChannelID,
			fmt.Sprintf("agent %s %s", b.Role, verb)); err != nil {
			return model.Binding{}, err
		}
		return bindingInTx(tx, bindingID)
	})
}

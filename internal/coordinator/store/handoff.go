package store

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// SetHandoffRuleResult is the outcome of an allow or deny.
type SetHandoffRuleResult struct {
	// Rule is the edge as it now stands. On a deny it is the removed rule, so
	// a client can report what was withdrawn rather than an empty record.
	Rule model.HandoffRule
	// Changed is false when the edge was already in the requested state. The
	// operation still succeeds — asking for an allow that already exists is not
	// an error — but no system message is emitted for a change that did not
	// happen.
	Changed bool
	// Event is the visible system message this change appended, if any.
	Event model.Message
}

// AllowHandoff permits an agent in fromRole to create work for toRole.
//
// The edge is directed. Allowing builder -> reviewer does not let the
// reviewer hand back, because a review loop that closes itself automatically
// is exactly the runaway the design's chain limits exist to bound.
func (s *Store) AllowHandoff(
	ctx context.Context, channelID model.ID, fromRole, toRole model.Name, key model.IdempotencyKey,
) (SetHandoffRuleResult, bool, error) {
	request := handoffRequest{ChannelID: channelID, From: fromRole, To: toRole, Allow: true}
	return idempotent(ctx, s, "handoff.allow", key, request, func(tx *sql.Tx) (SetHandoffRuleResult, error) {
		return s.setHandoffRule(tx, request)
	})
}

// DenyHandoff withdraws an edge. Denying an edge that does not exist succeeds
// and changes nothing: the requested state — "this handoff is not allowed" —
// already holds, and failing would make a cleanup script's second run an error.
func (s *Store) DenyHandoff(
	ctx context.Context, channelID model.ID, fromRole, toRole model.Name, key model.IdempotencyKey,
) (SetHandoffRuleResult, bool, error) {
	request := handoffRequest{ChannelID: channelID, From: fromRole, To: toRole, Allow: false}
	return idempotent(ctx, s, "handoff.deny", key, request, func(tx *sql.Tx) (SetHandoffRuleResult, error) {
		return s.setHandoffRule(tx, request)
	})
}

// handoffRequest is the fingerprinted identity of an ACL change.
type handoffRequest struct {
	ChannelID model.ID   `json:"channel_id"`
	From      model.Name `json:"from_role"`
	To        model.Name `json:"to_role"`
	Allow     bool       `json:"allow"`
}

// setHandoffRule applies one ACL change and appends its visible system message.
//
// The message shares the transaction with the change (the design: "Adding or removing
// an edge is an owner operation and emits a visible system message and audit
// event"). A separate commit would allow an ACL that changed with no record of
// who changed it or when, which is the one thing an audit trail of a security
// boundary must not permit.
func (s *Store) setHandoffRule(tx *sql.Tx, req handoffRequest) (SetHandoffRuleResult, error) {
	rule := model.HandoffRule{
		ID:        model.NewID(),
		ChannelID: req.ChannelID,
		FromRole:  req.From,
		ToRole:    req.To,
		CreatedAt: s.now(),
	}
	if err := rule.Validate(); err != nil {
		return SetHandoffRuleResult{}, err
	}
	if _, err := lockChannel(tx, req.ChannelID); err != nil {
		return SetHandoffRuleResult{}, err
	}
	// A rule may only name roles this channel actually binds. An edge to a role
	// that does not exist is not a policy, it is a typo that would sit in the
	// ACL looking like one.
	for _, role := range []model.Name{req.From, req.To} {
		if err := requireRole(tx, req.ChannelID, role); err != nil {
			return SetHandoffRuleResult{}, err
		}
	}

	ts := formatTime(rule.CreatedAt)
	res := SetHandoffRuleResult{Rule: rule}

	if req.Allow {
		out, err := tx.Exec(`INSERT INTO handoff_rules (id,channel_id,from_role,to_role,created_at)
			VALUES (?,?,?,?,?) ON CONFLICT (channel_id, from_role, to_role) DO NOTHING`,
			rule.ID, rule.ChannelID, rule.FromRole.String(), rule.ToRole.String(), ts)
		if err != nil {
			return SetHandoffRuleResult{}, fmt.Errorf("%w: allow handoff: %w", ErrConflict, err)
		}
		n, err := out.RowsAffected()
		if err != nil {
			return SetHandoffRuleResult{}, fmt.Errorf("%w: allow handoff: %w", ErrStore, err)
		}
		res.Changed = n > 0
	} else {
		out, err := tx.Exec(
			`DELETE FROM handoff_rules WHERE channel_id = ? AND from_role = ? AND to_role = ?`,
			req.ChannelID, req.From.String(), req.To.String())
		if err != nil {
			return SetHandoffRuleResult{}, fmt.Errorf("%w: deny handoff: %w", ErrStore, err)
		}
		n, err := out.RowsAffected()
		if err != nil {
			return SetHandoffRuleResult{}, fmt.Errorf("%w: deny handoff: %w", ErrStore, err)
		}
		res.Changed = n > 0
	}

	if !res.Changed {
		return res, nil
	}
	verb := "allowed"
	if !req.Allow {
		verb = "denied"
	}
	event, err := s.appendSystemMessage(tx, req.ChannelID,
		fmt.Sprintf("handoff %s: %s -> %s", verb, req.From, req.To))
	if err != nil {
		return SetHandoffRuleResult{}, err
	}
	res.Event = event
	return res, nil
}

// requireRole refuses an ACL edge naming a role the channel does not bind.
//
// Disabled bindings count: an edge may legitimately be configured for a role
// that is temporarily disabled, and refusing it would make re-enabling a
// binding also require rebuilding its ACL.
func requireRole(tx *sql.Tx, channelID model.ID, role model.Name) error {
	var exists int
	err := tx.QueryRow(`SELECT 1 FROM bindings WHERE channel_id = ? AND role = ? LIMIT 1`,
		channelID, role.String()).Scan(&exists)
	if err == sql.ErrNoRows {
		return fmt.Errorf("%w: no binding for role %q in this channel", ErrNotFound, role)
	}
	if err != nil {
		return fmt.Errorf("%w: check role %q: %w", ErrStore, role, err)
	}
	return nil
}

// ListHandoffRules returns a channel's allowed edges, ordered for display.
func (s *Store) ListHandoffRules(ctx context.Context, channelID model.ID) ([]model.HandoffRule, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id,channel_id,from_role,to_role,created_at FROM handoff_rules
		 WHERE channel_id = ? ORDER BY from_role, to_role`, channelID)
	if err != nil {
		return nil, fmt.Errorf("%w: list handoff rules: %w", ErrStore, err)
	}
	defer rows.Close()

	var out []model.HandoffRule
	for rows.Next() {
		var (
			r         model.HandoffRule
			createdAt string
		)
		if err := rows.Scan(&r.ID, &r.ChannelID, &r.FromRole, &r.ToRole, &createdAt); err != nil {
			return nil, fmt.Errorf("%w: scan handoff rule: %w", ErrStore, err)
		}
		if r.CreatedAt, err = parseTime(createdAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// ErrConflict reports a request refused because it would violate a
// coordinator invariant, as opposed to an infrastructure failure.
var ErrConflict = errors.New("conflict")

// ErrNotFound reports a referenced record that does not exist.
var ErrNotFound = errors.New("not found")

// ErrKeyReused reports an idempotency key presented with a different request
// from the one it was first used for.
//
// It is distinct from ErrConflict rather than a flavour of it because the two
// need different client behaviour: a conflict means the request was refused and
// may be corrected, while this means the *key* is spent and the client must
// mint a new one. It wraps nothing, so a transport that maps ErrConflict cannot
// swallow it by accident.
var ErrKeyReused = errors.New("idempotency key reused for a different request")

// inTx runs fn inside a single transaction, rolling back on any error.
//
// Every operation in this package that must be atomic goes through here, so
// no caller can accidentally split a multi-statement invariant across
// autocommit statements. The rollback is deferred rather than written at each
// return, because an early return that forgets it would leave the single
// pooled connection holding an open transaction and wedge the coordinator.
func inTx(ctx context.Context, db *sql.DB, fn func(*sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("%w: begin transaction: %w", ErrStore, err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()

	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		// Deferred foreign keys and partial unique indexes are checked here,
		// so a commit failure is a real invariant violation and not just
		// infrastructure noise.
		return fmt.Errorf("%w: commit: %w", ErrStore, err)
	}
	committed = true
	return nil
}

// Operation names for the idempotency record.
//
// Only the operations a refusal can consume a key for are named here. A
// rejection has to present the *same* operation as the write it replaces
// (RecordRejection), and a literal repeated in two packages is a literal that
// eventually differs by one character, at which point one key silently buys both
// a refusal and a write.
const (
	OpMessageAppend    = "message.append"
	OpBindingCreate    = "binding.create"
	OpBindingSetConfig = "binding.set_config"
	OpSystemJobCreate  = "job.create_system"
)

// Counter names allocated from the counters table.
const (
	counterQueueSeq    = "queue_seq"
	counterEventCursor = "event_cursor"
)

// nextCounter allocates the next value of a monotonic counter inside tx.
//
// The counter is a row rather than a Go variable so the ticket is atomic with
// the work it labels and survives restart. UPDATE ... RETURNING performs the
// read and the increment in one statement, so two transactions cannot read the
// same value; with WAL the second simply blocks on the row until the first
// commits or rolls back.
func nextCounter(tx *sql.Tx, name string) (int64, error) {
	var v int64
	err := tx.QueryRow(
		`UPDATE counters SET value = value + 1 WHERE name = ? RETURNING value`, name,
	).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, fmt.Errorf("%w: counter %q is missing from the database", ErrStore, name)
	}
	if err != nil {
		return 0, fmt.Errorf("%w: allocate %s: %w", ErrStore, name, err)
	}
	return v, nil
}

// requestDigest is the stable fingerprint of one operation's request record.
//
// It is what makes reuse detection general: every field
// the caller supplied participates, so a new mutating operation is covered the
// moment it passes its request through, and no handler has to remember which of
// its own fields identify the resource.
//
// The digest is taken over the *store's* request struct rather than the client's
// wire body deliberately. Service-layer normalisation — a canonicalized project
// root, a defaulted dispatch mode — happens before this point, so two spellings
// of the same request are one digest, and a request that differs only after
// normalisation is correctly not a reuse.
//
// It is a one-way hash. For an accepted request that is barely a property: the
// data is about to be stored in this same database in full. For a refused one it
// is the whole point — see Fingerprint, which is how content that must never be
// stored can still identify the request that carried it.
//
// Stability is a property of the Go struct, so adding a field to a request type
// changes every digest it produces. That makes an upgrade mid-retry read as a
// different request and refuse the key, which is the failing-closed direction:
// the client mints a new key instead of receiving a result it cannot verify.
func requestDigest(request any) (string, error) {
	encoded, err := json.Marshal(request)
	if err != nil {
		return "", fmt.Errorf("%w: fingerprint request: %w", ErrStore, err)
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}

// Fingerprint returns the stable one-way identity of a request the store will
// not be given in full.
//
// The pre-persistence gate refuses content before it can be written,
// which leaves the refusal needing an identity it cannot derive from anything
// stored: two different refused messages produce the same redacted finding often
// enough that comparing findings answered a *different* request with an earlier
// result. A SHA-256 over the complete normalized request
// closes that without keeping the content: the digest is not the match and
// cannot be reversed.
//
// It is a plain unkeyed digest, so it is stated precisely rather than
// generously: an attacker holding the database and every other field of a
// request can test candidate values against it. What makes that uninteresting
// here is the refused content itself — the reviewed pre-persistence rules match
// high-entropy credential formats, whose keyspace defeats enumeration. A future
// rule over guessable content would not inherit that property, which is a reason
// to keep the design's list short rather than a reason to key this hash.
//
// It is the same function the accepted path uses, deliberately. One hashing
// implementation means a refusal and a write cannot disagree about what "the
// same request" is.
func Fingerprint(request any) (string, error) { return requestDigest(request) }

// idempotent runs fn under an operation/key pair, replaying the original
// result if this key has already been used for this same request.
//
// This is the store half of acceptance scenario 18. The recorded result and
// the work commit in the same transaction, so a crash between doing the work
// and recording the key is impossible — either both happened or neither did.
//
// The request is fingerprinted and compared on replay. Without that comparison
// a key reused for a *different* request is answered with the earlier result,
// which is indistinguishable from success to the client that sent it; migration
// 2 added the column that makes the check possible for every operation at once.
// A stored digest of "" is a row written before that migration: it is replayed
// without comparison rather than refused, because breaking an in-flight retry at
// upgrade time would be a certain harm inflicted to prevent a possible one.
//
// An empty key skips the record entirely and simply runs fn in a transaction.
// Coordinator-internal operations have no client to retry them, and inventing
// a synthetic key for them would fill the table with rows nothing will ever
// look up.
//
// Concurrency: the pool is limited to one connection, so two identical
// in-flight requests serialize and the second observes the recorded result
// rather than racing to insert the same primary key.
func idempotent[T any](
	ctx context.Context,
	s *Store,
	operation string,
	key model.IdempotencyKey,
	request any,
	fn func(*sql.Tx) (T, error),
) (result T, replayed bool, err error) {
	digest := ""
	if key != "" {
		if _, perr := model.ParseIdempotencyKey(key.String()); perr != nil {
			var zero T
			return zero, false, perr
		}
		if digest, err = requestDigest(request); err != nil {
			var zero T
			return zero, false, err
		}
	}

	err = inTx(ctx, s.db, func(tx *sql.Tx) error {
		if key != "" {
			var stored, storedDigest string
			qerr := tx.QueryRow(
				`SELECT result_json, request_digest FROM idempotency_keys
				 WHERE operation = ? AND key = ?`,
				operation, key.String(),
			).Scan(&stored, &storedDigest)
			switch {
			case qerr == nil:
				if storedDigest != "" && storedDigest != digest {
					// The key is deliberately not echoed. It came from the
					// client, so repeating it tells them nothing they do not
					// have, and error strings reach logs and issue reports.
					return fmt.Errorf("%w: this key was first used for a different %s request",
						ErrKeyReused, operation)
				}
				// Replay: return exactly what the first call returned, and do
				// no work. Re-running fn would create duplicate messages or
				// start duplicate jobs, which is the whole failure this
				// prevents.
				if uerr := json.Unmarshal([]byte(stored), &result); uerr != nil {
					return fmt.Errorf("%w: decode recorded result for %s/%s: %w",
						ErrStore, operation, key, uerr)
				}
				replayed = true
				return nil
			case errors.Is(qerr, sql.ErrNoRows):
				// First use of this key; fall through and do the work.
			default:
				return fmt.Errorf("%w: read idempotency key: %w", ErrStore, qerr)
			}
		}

		out, ferr := fn(tx)
		if ferr != nil {
			return ferr
		}
		result = out

		if key != "" {
			encoded, merr := json.Marshal(out)
			if merr != nil {
				return fmt.Errorf("%w: encode result for %s/%s: %w", ErrStore, operation, key, merr)
			}
			if _, ierr := tx.Exec(
				`INSERT INTO idempotency_keys (operation, key, result_json, request_digest, created_at)
				 VALUES (?, ?, ?, ?, ?)`,
				operation, key.String(), string(encoded), digest, formatTime(s.now()),
			); ierr != nil {
				return fmt.Errorf("%w: record idempotency key: %w", ErrStore, ierr)
			}
		}
		return nil
	})
	if err != nil {
		var zero T
		return zero, false, err
	}
	return result, replayed, nil
}

// nullString converts an optional value to a NULL-able argument.
//
// The distinction matters throughout the schema: a NULL usage counter means
// the provider reported nothing, while zero would assert it reported zero.
func nullString[T ~string](v T) any {
	if v == "" {
		return nil
	}
	return string(v)
}

// nullTime converts an optional timestamp to a NULL-able argument. A zero
// time means unset, which is stored as NULL rather than as the zero instant.
func nullTime(t time.Time) any {
	if t.IsZero() {
		return nil
	}
	return formatTime(t)
}

// scanString reads a NULL-able text column into a string-like type.
func scanString[T ~string](src sql.NullString) T {
	if !src.Valid {
		return ""
	}
	return T(src.String)
}

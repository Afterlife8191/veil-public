// Package auth owns Veil v2's owner bearer token: its generation, its private
// on-disk representation, constant-time verification, and rotation.
//
// It sits below the HTTP layer because three unrelated callers need the same
// token and would otherwise each grow their own copy of the file format: the
// daemon creates it at bootstrap, the API middleware verifies every owner
// request against it, and the client reads it to authenticate. Placing it in
// httpapi would make the daemon and the client import an HTTP package to learn
// a file layout.
//
// Package placement note: the design's package list does not name this package,
// for the same reason it does not name paths — that list names the domain
// layers, not every leaf. It imports nothing from coordinator except paths, so it
// introduces no cycle and inverts no dependency.
//
// What the token is and is not: it prevents
// accidental privilege use by a cooperative agent process that was never given
// it. It is not a security boundary against a malicious or prompt-injected
// same-user process, which can read the file directly. Nothing in this package
// should be described as isolation.
package auth

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"

	"github.com/Afterlife8191/veil-public/internal/coordinator/paths"
)

// ErrNoToken reports a missing owner token file.
//
// It is distinguished from a malformed one so `daemon status` can fall back to
// the data-free health result when the token is simply absent without
// also swallowing the case where a token exists but is unreadable garbage.
var ErrNoToken = errors.New("owner token not found")

// ErrMalformedToken reports a token file that exists but does not hold a
// usable token.
var ErrMalformedToken = errors.New("owner token is malformed")

// ErrTokenRotated is the cancellation cause given to owner-authenticated
// streams that were established with a superseded token.
var ErrTokenRotated = errors.New("owner token rotated")

// ErrDurabilityUnconfirmed reports a rotation that took effect but whose
// directory entry could not be flushed to stable storage.
//
// It is a warning about a future crash, never a failure of the rotation
// itself: the new token is already the one every reader of the directory sees
// and the old one is already invalid.
var ErrDurabilityUnconfirmed = errors.New("owner token rotated but its durability is unconfirmed")

// tokenBytes is the entropy behind the token. 32 bytes is well past any
// feasible guessing attack against a local socket and keeps the encoded form
// short enough to paste.
const tokenBytes = 32

// tokenPattern is what a token file must contain after trimming surrounding
// whitespace.
//
// The rule is deliberately narrow. A token is compared as an exact string and
// travels in an HTTP header, so anything outside the URL-safe base64 alphabet
// is either corruption or an injection attempt, and a file that has been
// truncated or partially overwritten must fail loudly rather than authenticate
// something shorter.
var tokenPattern = regexp.MustCompile(`^[A-Za-z0-9_-]{32,512}$`)

// Token is an owner bearer token.
//
// The value is unexported and String is redacted so that a token cannot reach
// a log line, an error, or an audit record through ordinary formatting
// (the design: "Token values never appear in output or audit records").
// Reaching the raw value takes the deliberately conspicuous Reveal, which
// makes an accidental disclosure greppable.
type Token struct{ raw string }

// String renders the token as a redaction. It exists to make fmt-family
// formatting safe by default, not to be parsed.
func (t Token) String() string { return "[redacted owner token]" }

// GoString makes %#v redacted too; a struct dump is exactly how a secret
// escapes into a log.
func (t Token) GoString() string { return "auth.Token{[redacted]}" }

// Reveal returns the raw token. Every call site is a disclosure decision:
// writing the file, and setting a client's Authorization header.
func (t Token) Reveal() string { return t.raw }

// IsZero reports whether the token is unset.
func (t Token) IsZero() bool { return t.raw == "" }

// newToken generates a fresh random token.
func newToken() (Token, error) {
	b := make([]byte, tokenBytes)
	if _, err := rand.Read(b); err != nil {
		return Token{}, fmt.Errorf("generate owner token: %w", err)
	}
	return Token{raw: base64.RawURLEncoding.EncodeToString(b)}, nil
}

// parseToken validates the contents of a token file.
func parseToken(b []byte) (Token, error) {
	raw := strings.TrimSpace(string(b))
	if raw == "" {
		return Token{}, fmt.Errorf("%w: file is empty", ErrMalformedToken)
	}
	if !tokenPattern.MatchString(raw) {
		// The offending value is deliberately not quoted into the error: if the
		// file does hold a real token, echoing it here would defeat the whole
		// point of the type.
		return Token{}, fmt.Errorf("%w: contents do not match %s", ErrMalformedToken, tokenPattern)
	}
	return Token{raw: raw}, nil
}

// Owner holds the current owner token, its generation, and the streams
// authenticated against it.
//
// The generation is what makes rotation observable: every verification reports
// the generation it matched, so a long-lived stream can be torn down when its
// generation is superseded without the stream layer needing to know
// anything about token values.
type Owner struct {
	path string

	// mu guards the token switch. Rotate takes it for writing, so every
	// concurrent verification blocks and then resumes against the new token —
	// the "authentication write lock" an earlier review requires.
	mu   sync.RWMutex
	tok  Token
	gen  uint64
	fsOK bool // whether path holds a token this process may replace

	// regMu guards the stream registry.
	//
	// Lock order is regMu before mu, never the reverse: RegisterStream holds
	// regMu while reading the current generation, and nothing that holds mu
	// ever takes regMu — Rotate releases mu before cancelBefore runs. Adding a
	// path that takes regMu under mu would introduce the deadlock this order
	// exists to prevent.
	regMu   sync.Mutex
	nextReg uint64
	regs    map[uint64]registration

	// syncDir flushes a directory entry. It is a field so a test can inject
	// the post-rename failure that an earlier review turned up; production
	// code never replaces it.
	syncDir func(dir string) error
}

type registration struct {
	gen    uint64
	cancel context.CancelCauseFunc
}

// Create writes a new random token at path and returns the owner.
//
// Creation is exclusive: it fails rather than overwrite an existing token, so
// a second coordinator start can never silently invalidate the token a running
// one handed out.
func Create(path string) (*Owner, error) {
	tok, err := newToken()
	if err != nil {
		return nil, err
	}
	f, err := paths.CreateExclusive(path)
	if err != nil {
		return nil, err
	}
	if err := writeToken(f, path, tok); err != nil {
		os.Remove(path)
		return nil, err
	}
	return newOwner(path, tok, true), nil
}

// Load reads an existing token, refusing one whose file is not a private,
// regular file this user owns.
func Load(path string) (*Owner, error) {
	if err := paths.VerifyPrivateFile(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: %s", ErrNoToken, path)
		}
		return nil, err
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read owner token: %w", err)
	}
	tok, err := parseToken(b)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return newOwner(path, tok, true), nil
}

// LoadOrCreate loads the token at path, creating it if absent.
//
// The create arm races with any other process doing the same thing; the loser
// of that race sees ErrExist from the exclusive create and re-reads, so both
// end up with the same token rather than one clobbering the other. In practice
// the daemon holds the coordinator lock before calling this, and the race is
// only reachable from tooling.
func LoadOrCreate(path string) (*Owner, error) {
	o, err := Load(path)
	switch {
	case err == nil:
		return o, nil
	case !errors.Is(err, ErrNoToken):
		return nil, err
	}
	o, err = Create(path)
	if errors.Is(err, os.ErrExist) {
		return Load(path)
	}
	return o, err
}

// FromValue builds an Owner around an already-known token value, without a
// backing file. It is for clients, which authenticate but never rotate.
func FromValue(raw string) (*Owner, error) {
	tok, err := parseToken([]byte(raw))
	if err != nil {
		return nil, err
	}
	return newOwner("", tok, false), nil
}

func newOwner(path string, tok Token, fsOK bool) *Owner {
	return &Owner{
		path:    path,
		tok:     tok,
		gen:     1,
		fsOK:    fsOK,
		regs:    make(map[uint64]registration),
		syncDir: syncDir,
	}
}

// Token returns the current owner token.
func (o *Owner) Token() Token {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.tok
}

// Generation returns the current token generation, which increments on every
// successful rotation.
func (o *Owner) Generation() uint64 {
	o.mu.RLock()
	defer o.mu.RUnlock()
	return o.gen
}

// Verify reports whether presented is the current owner token, and which
// generation it matched.
//
// The comparison is constant-time so a caller cannot learn the token one byte
// at a time from response timing. The length check that ConstantTimeCompare
// performs internally leaks only the length, which the format already fixes.
func (o *Owner) Verify(presented string) (generation uint64, ok bool) {
	o.mu.RLock()
	defer o.mu.RUnlock()
	if o.tok.IsZero() || presented == "" {
		return 0, false
	}
	if subtle.ConstantTimeCompare([]byte(presented), []byte(o.tok.raw)) != 1 {
		return 0, false
	}
	return o.gen, true
}

// Rotation is the outcome of a completed rotation.
//
// It is a struct rather than a bare generation because a rotation has two
// independent outcomes to report: whether the new token is live (it is, or
// Rotate returned an error) and whether that replacement is known to have
// reached stable storage.
type Rotation struct {
	// Generation is the new token generation.
	Generation uint64
	// DurabilityWarning is non-nil when the new token is live and visible on
	// disk but its directory entry could not be flushed, so a power failure
	// could resurrect the old token. It wraps ErrDurabilityUnconfirmed. The
	// rotation still happened: the caller must report this, not retry it.
	DurabilityWarning error
}

// Rotate installs a new random token and invalidates the old one.
//
// The sequence is the one an earlier review specifies, and the order is the whole point:
//
// 1. take the authentication write lock, blocking every verification;
// 2. write the new token to a temporary file in the same directory, fsync it,
// and rename it over the old one — an atomic replacement, so a crash
// leaves either the whole old token or the whole new one and never a
// truncated file;
// 3. switch the in-memory verifier and bump the generation;
// 4. release the lock, so blocked authentications resume against the new
// token and the old one is already invalid;
// 5. cancel every stream established under a superseded generation.
//
// A failure before the rename leaves the old token in force, which is the safe
// direction: nothing has been invalidated and the caller can retry. A failure
// *after* the rename is not that case, and must not be reported as one — the
// file on disk already holds the new token, so steps 3-5 run anyway and the
// failure is returned as a durability warning. Treating it as a rotation
// failure would leave the daemon accepting a token no client can read while
// the credential it was asked to invalidate stayed valid.
func (o *Owner) Rotate() (Rotation, error) {
	if !o.fsOK {
		return Rotation{}, errors.New("owner token has no backing file to rotate")
	}
	next, err := newToken()
	if err != nil {
		return Rotation{}, err
	}

	gen, warning, err := o.installToken(next)
	if err != nil {
		return Rotation{}, err
	}
	o.cancelBefore(gen)
	return Rotation{Generation: gen, DurabilityWarning: warning}, nil
}

// installToken performs steps 1-4 of Rotate under the authentication write
// lock. It is a separate function so the lock is released by a deferred
// unlock before any stream cancellation runs.
//
// It returns a non-nil error only when the token on disk is still the old one.
func (o *Owner) installToken(next Token) (gen uint64, warning error, err error) {
	o.mu.Lock()
	defer o.mu.Unlock()

	installed, err := o.replaceTokenFile(next)
	if !installed {
		return 0, nil, err
	}
	o.tok = next
	o.gen++
	return o.gen, err, nil
}

// replaceTokenFile atomically replaces the token file with tok.
//
// The two results are deliberately separate. installed reports what the file
// system now holds; err reports what went wrong. Both can be true at once: a
// rename that succeeded and a directory flush that did not.
func (o *Owner) replaceTokenFile(tok Token) (installed bool, err error) {
	path := o.path
	dir := filepath.Dir(path)

	// The temporary file must share a directory with its target: rename is
	// only atomic within a filesystem, and that directory is already the
	// verified 0700 state directory.
	f, err := os.CreateTemp(dir, ".owner.token.*")
	if err != nil {
		return false, fmt.Errorf("create replacement owner token: %w", err)
	}
	tmp := f.Name()
	defer os.Remove(tmp) // no-op once the rename has consumed it

	// CreateTemp already uses 0600, but the mode is masked by the umask on
	// some systems and this file holds the secret for its whole short life.
	if err := f.Chmod(paths.FileMode); err != nil {
		f.Close()
		return false, fmt.Errorf("set mode on replacement owner token: %w", err)
	}
	if err := writeToken(f, tmp, tok); err != nil {
		return false, err
	}
	if err := os.Rename(tmp, path); err != nil {
		return false, fmt.Errorf("install owner token: %w", err)
	}

	// Past this point the new token is what every reader of the directory
	// sees, so every return says installed.

	// Fsync the directory so the rename itself survives a power failure, not
	// just the bytes it points at. A failure here is reported but does not
	// undo the rotation: pretending otherwise would leave memory and disk
	// disagreeing about which token is live.
	if err := o.syncDir(dir); err != nil {
		return true, fmt.Errorf("%w: %w", ErrDurabilityUnconfirmed, err)
	}
	return true, nil
}

// writeToken writes tok to an open file and flushes it to stable storage.
func writeToken(f *os.File, name string, tok Token) error {
	// The trailing newline keeps the file usable with ordinary shell tools;
	// parseToken trims it back off.
	if _, err := f.WriteString(tok.Reveal() + "\n"); err != nil {
		f.Close()
		return fmt.Errorf("write owner token: %w", err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return fmt.Errorf("flush owner token to %s: %w", name, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close owner token %s: %w", name, err)
	}
	return nil
}

// syncDir flushes a directory entry change.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// RegisterStream records a long-lived owner-authenticated connection so that
// rotation can tear it down, and returns a release function the connection
// must call when it ends.
//
// The registry holds cancel functions rather than connections: this package
// has no business knowing what an SSE response or an HTTP handler is, and a
// cancellable context is the one thing every long-lived caller already has.
//
// A stream authenticates before it registers, and a rotation can complete in
// that gap — installToken bumps the generation and cancelBefore sweeps a
// registry this stream has not joined yet, so a sweep alone would leave an
// old-token stream open forever. Closing the gap needs both halves: this check
// catches a rotation that already finished, and holding regMu across it means
// a rotation that has not yet swept must wait and will find the registration
// below. There is no interleaving in which a superseded stream survives.
func (o *Owner) RegisterStream(generation uint64, cancel context.CancelCauseFunc) (release func()) {
	o.regMu.Lock()
	defer o.regMu.Unlock()

	if generation < o.Generation() {
		cancel(ErrTokenRotated)
		// Nothing was registered, so there is nothing to release. The caller
		// still defers this, and a caller must not have to know which arm ran.
		return func() {}
	}

	o.nextReg++
	id := o.nextReg
	o.regs[id] = registration{gen: generation, cancel: cancel}
	return func() {
		o.regMu.Lock()
		defer o.regMu.Unlock()
		delete(o.regs, id)
	}
}

// cancelBefore cancels every registered stream authenticated under a
// generation older than gen.
//
// Cancellation is not deregistration: each stream releases its own
// registration as it unwinds, so a stream that is slow to notice does not make
// rotation slow to return.
func (o *Owner) cancelBefore(gen uint64) {
	o.regMu.Lock()
	defer o.regMu.Unlock()
	for _, r := range o.regs {
		if r.gen < gen {
			r.cancel(ErrTokenRotated)
		}
	}
}

// StreamCount reports how many long-lived connections are registered. It
// exists for status reporting and tests.
func (o *Owner) StreamCount() int {
	o.regMu.Lock()
	defer o.regMu.Unlock()
	return len(o.regs)
}

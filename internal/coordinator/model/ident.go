package model

import (
	"errors"
	"fmt"
	"regexp"
)

// ErrInvalidIdentifier reports a value that failed its charset or length rule.
var ErrInvalidIdentifier = errors.New("invalid identifier")

// Identifier patterns.
//
// Every pattern below is anchored with ^ and $. In Go's regexp, with the
// multi-line flag unset, $ matches only at end of text and — unlike PCRE — it
// does not match before a trailing newline. A value such as "builder\n"
// is therefore rejected, which is what keeps a crafted name from carrying a
// newline into a path, an argument array, or a rendered audit line.
var (
	// namePattern governs channels, roles, and agent identities. It is the
	// same rule v1 applies (internal/veil/validate.go): no dots, no path
	// separators, no leading hyphen, no empty value. v2 keeps it byte-for-byte
	// so a v1 import cannot produce a name v2 would treat differently.
	namePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}$`)

	// configValuePattern governs binding model and effort values. It is quoted
	// verbatim from the design: no leading dash, no whitespace, no
	// control bytes. Veil keeps no model or effort catalog — beyond this
	// syntactic gate the values are opaque provider data passed through to the
	// CLI.
	configValuePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:\[\]-]{0,127}$`)

	// sessionIDPattern governs opaque provider session and thread IDs.
	//
	// The design requires these stay opaque, so the rule
	// is deliberately permissive about content and strict only about what
	// makes a value dangerous to hand to a provider as an argument array
	// element: a leading dash would be parsed as a flag, and whitespace or
	// control bytes would corrupt argv and rendered output. Path separators
	// are excluded as well so that a session ID can never gain a traversal
	// foothold if a later layer misuses it in a path.
	//
	// Both providers observed in the provider spikes emit UUIDs, which
	// this comfortably accepts. A future provider format that fails this gate
	// surfaces as an actionable error rather than silent corruption, which is
	// the behavior the design requires.
	sessionIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:@+=-]{0,254}$`)

	// idempotencyKeyPattern governs the client-generated key on every mutating
	// request. It is stored and compared as an exact
	// string, so the rule only has to keep it bounded and free of bytes that
	// would corrupt logs or audit rendering.
	idempotencyKeyPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)
)

// Name is a validated channel, role, or agent identifier.
type Name string

// ParseName validates v as a channel/role/agent identifier. kind names the
// field for the error message.
func ParseName(kind, v string) (Name, error) {
	if !namePattern.MatchString(v) {
		return "", fmt.Errorf("%w: %s %q must match %s", ErrInvalidIdentifier, kind, v, namePattern.String())
	}
	return Name(v), nil
}

// String returns the identifier text.
func (n Name) String() string { return string(n) }

// ConfigValue is a validated binding model or effort value.
//
// The zero value means unset, which is distinct from any valid value: an
// unset model or effort adds no provider flag and leaves the provider CLI's
// own default in effect under the authenticated subscription.
type ConfigValue string

// ParseConfigValue validates a binding model or effort value against
// the design. kind is "model" or "effort" for the error message.
func ParseConfigValue(kind, v string) (ConfigValue, error) {
	if !configValuePattern.MatchString(v) {
		return "", fmt.Errorf("%w: %s %q must match %s", ErrInvalidIdentifier, kind, v, configValuePattern.String())
	}
	return ConfigValue(v), nil
}

// Set reports whether the value is configured. An unset value is not an
// error; it selects the provider default.
func (c ConfigValue) Set() bool { return c != "" }

// String returns the value text, empty when unset.
func (c ConfigValue) String() string { return string(c) }

// ProviderSessionID is a validated opaque provider session or thread ID.
type ProviderSessionID string

// ParseProviderSessionID validates an opaque provider session identifier
// before it is persisted or placed in a provider argument array.
func ParseProviderSessionID(v string) (ProviderSessionID, error) {
	if !sessionIDPattern.MatchString(v) {
		return "", fmt.Errorf("%w: provider session id must match %s", ErrInvalidIdentifier, sessionIDPattern.String())
	}
	return ProviderSessionID(v), nil
}

// String returns the identifier text.
func (p ProviderSessionID) String() string { return string(p) }

// IdempotencyKey is a validated client-supplied mutation key.
type IdempotencyKey string

// ParseIdempotencyKey validates the key carried by a mutating request.
func ParseIdempotencyKey(v string) (IdempotencyKey, error) {
	if !idempotencyKeyPattern.MatchString(v) {
		return "", fmt.Errorf("%w: idempotency key must match %s", ErrInvalidIdentifier, idempotencyKeyPattern.String())
	}
	return IdempotencyKey(v), nil
}

// String returns the key text.
func (k IdempotencyKey) String() string { return string(k) }

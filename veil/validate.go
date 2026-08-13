package veil

import (
	"fmt"
	"regexp"
)

// namePattern is the accepted charset for any identifier that becomes a path or
// filename component (role, agent, sender, recipient box, board row). It forbids
// path separators, dots (so "." and ".." cannot appear), and empty values, which
// closes filesystem-escape and id-corruption vectors from CLI args / env vars.
var namePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,63}$`)

// ValidateName rejects an identifier that is unsafe to use as a path or filename
// component. kind names the field for the error message.
func ValidateName(kind, v string) error {
	if !namePattern.MatchString(v) {
		return fmt.Errorf("invalid %s %q: must match %s", kind, v, namePattern.String())
	}
	return nil
}

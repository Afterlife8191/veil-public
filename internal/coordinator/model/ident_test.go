package model

import (
	"errors"
	"strings"
	"testing"
)

func TestParseName(t *testing.T) {
	tests := []struct {
		name string
		in   string
		ok   bool
	}{
		{"simple", "builder", true},
		{"digits", "channel1", true},
		{"leading digit", "1channel", true},
		{"internal hyphens", "a-b-c", true},
		{"single char", "a", true},
		{"64 chars", "a" + strings.Repeat("b", 63), true},

		{"empty", "", false},
		{"65 chars", "a" + strings.Repeat("b", 64), false},
		{"leading hyphen", "-role", false},
		{"uppercase", "Builder", false},
		{"underscore", "arti_ficer", false},
		{"dot", "arti.ficer", false},
		{"dot dot", "..", false},
		{"slash", "a/b", false},
		{"backslash", `a\b`, false},
		{"space", "a b", false},
		{"null byte", "a\x00b", false},
		// The load-bearing case. Go's regexp leaves the multi-line flag
		// unset by default and its $ does not match before a trailing
		// newline, unlike PCRE. If that ever changed, a crafted name could
		// carry a newline into a path or a rendered audit line.
		{"trailing newline", "builder\n", false},
		{"leading newline", "\nbuilder", false},
		{"embedded newline", "arti\nficer", false},
		{"trailing carriage return", "builder\r", false},
		{"unicode homoglyph", "artificеr", false},
		{"path traversal", "../../etc/passwd", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseName("role", tc.in)
			if tc.ok {
				if err != nil {
					t.Fatalf("ParseName(%q) = %v, want accepted", tc.in, err)
				}
				if got.String() != tc.in {
					t.Fatalf("ParseName(%q) returned %q", tc.in, got)
				}
				return
			}
			if err == nil {
				t.Fatalf("ParseName(%q) accepted, want rejection", tc.in)
			}
			if !errors.Is(err, ErrInvalidIdentifier) {
				t.Fatalf("ParseName(%q) error = %v, want ErrInvalidIdentifier", tc.in, err)
			}
		})
	}
}

// TestParseNameMatchesV1 pins the rule to v1's, so a v1 import cannot produce
// a name that the two versions treat differently.
func TestParseNameMatchesV1(t *testing.T) {
	const v1Pattern = `^[a-z0-9][a-z0-9-]{0,63}$`
	if got := namePattern.String(); got != v1Pattern {
		t.Fatalf("name pattern drifted from v1: got %s, want %s", got, v1Pattern)
	}
}

func TestParseConfigValue(t *testing.T) {
	// The pattern is quoted from the design.
	const designPattern = `^[A-Za-z0-9][A-Za-z0-9._:\[\]-]{0,127}$`
	if got := configValuePattern.String(); got != designPattern {
		t.Fatalf("config value pattern drifted from the design: got %s, want %s", got, designPattern)
	}

	tests := []struct {
		name string
		in   string
		ok   bool
	}{
		{"claude alias", "opus", true},
		{"claude effort", "xhigh", true},
		{"dated model", "claude-opus-5", true},
		{"bracketed variant", "claude-opus-5[1m]", true},
		{"dotted", "gpt-5.6-sol", true},
		{"colon", "vendor:model", true},
		// Underscore is inside the design's character class
		// (A-Za-z0-9 . _ : [ ] -), so it is accepted deliberately.
		{"underscore", "gpt_5", true},
		{"128 chars", "a" + strings.Repeat("b", 127), true},

		{"empty", "", false},
		{"129 chars", "a" + strings.Repeat("b", 128), false},
		// Leading dash is the argv-injection case: an unvalidated value
		// would be parsed by the provider CLI as another flag.
		{"leading dash", "-opus", false},
		{"double dash flag", "--dangerously-skip-permissions", false},
		{"space", "opus high", false},
		{"tab", "opus\thigh", false},
		{"newline", "opus\n", false},
		{"null byte", "opus\x00", false},
		{"ansi escape", "opus\x1b[31m", false},
		{"shell metachar", "opus;rm -rf /", false},
		{"backtick", "opus`id`", false},
		{"dollar", "opus$(id)", false},
		{"slash", "opus/high", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseConfigValue("model", tc.in)
			if tc.ok && err != nil {
				t.Fatalf("ParseConfigValue(%q) = %v, want accepted", tc.in, err)
			}
			if !tc.ok && err == nil {
				t.Fatalf("ParseConfigValue(%q) accepted, want rejection", tc.in)
			}
		})
	}
}

func TestConfigValueUnsetIsNotAnError(t *testing.T) {
	var unset ConfigValue
	if unset.Set() {
		t.Fatal("zero ConfigValue reports Set() = true")
	}
	if unset.String() != "" {
		t.Fatalf("zero ConfigValue renders %q", unset)
	}
}

func TestParseProviderSessionID(t *testing.T) {
	tests := []struct {
		name string
		in   string
		ok   bool
	}{
		// Both shapes observed live in the provider spikes.
		{"claude uuid v4", "0842d574-6749-4eff-b233-be601b414f64", true},
		{"codex uuid v7", "019f94ca-e53e-70e3-9fe4-3e90b0ce0685", true},
		{"prefixed opaque", "thr-abc123", true},
		{"base64ish", "aGVsbG8=", true},
		{"255 chars", "a" + strings.Repeat("b", 254), true},

		{"empty", "", false},
		{"256 chars", "a" + strings.Repeat("b", 255), false},
		{"leading dash", "-rf", false},
		{"space", "abc def", false},
		{"newline", "abc\n", false},
		{"null", "abc\x00", false},
		{"forward slash", "../../etc/passwd", false},
		{"backslash", `a\b`, false},
		{"ansi escape", "abc\x1b[2J", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseProviderSessionID(tc.in)
			if tc.ok && err != nil {
				t.Fatalf("ParseProviderSessionID(%q) = %v, want accepted", tc.in, err)
			}
			if !tc.ok && err == nil {
				t.Fatalf("ParseProviderSessionID(%q) accepted, want rejection", tc.in)
			}
		})
	}
}

func TestParseIdempotencyKey(t *testing.T) {
	tests := []struct {
		name string
		in   string
		ok   bool
	}{
		{"uuid", "0842d574-6749-4eff-b233-be601b414f64", true},
		{"opaque", "post.msg:42", true},
		{"128 chars", "a" + strings.Repeat("b", 127), true},

		{"empty", "", false},
		{"129 chars", "a" + strings.Repeat("b", 128), false},
		{"leading dash", "-key", false},
		{"space", "a b", false},
		{"newline", "a\n", false},
		{"null", "a\x00", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseIdempotencyKey(tc.in)
			if tc.ok && err != nil {
				t.Fatalf("ParseIdempotencyKey(%q) = %v, want accepted", tc.in, err)
			}
			if !tc.ok && err == nil {
				t.Fatalf("ParseIdempotencyKey(%q) accepted, want rejection", tc.in)
			}
		})
	}
}

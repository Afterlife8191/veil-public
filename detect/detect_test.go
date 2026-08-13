package detect

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestRedactBoundary pins the length at which a match stops being fully masked.
//
// This is the one number in the package with a security consequence rather than
// a cosmetic one. Redact keeps 4 leading and 2 trailing runes, so at 8 runes it
// would reveal 6 of them — three quarters of the secret — which is why anything
// that short is masked entirely. The boundary is asserted from both sides
// because a comparison that drifted by one would still look reasonable.
func TestRedactBoundary(t *testing.T) {
	cases := []struct {
		name  string
		in    string
		want  string
		masks bool
	}{
		{"empty", "", "…", true},
		{"one rune", "a", "…", true},
		{"seven runes", "1234567", "…", true},
		{"eight runes", "12345678", "…", true},
		{"nine runes", "123456789", "1234…89", false},
		// Runes, not bytes: a multibyte match must not be sliced mid-character,
		// and its length must be counted in characters.
		{"eight multibyte runes", "ありがとうござい", "…", true},
		{"nine multibyte runes", "ありがとうございま", "ありがと…いま", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := Redact(tc.in)
			if got != tc.want {
				t.Fatalf("Redact(%q) = %q, want %q", tc.in, got, tc.want)
			}
			if tc.masks && got != "…" {
				t.Errorf("a match of %d runes was not fully masked", len([]rune(tc.in)))
			}
		})
	}
}

// TestRedactNeverLeaksALongRun is the property behind the boundary: no run of
// more than 8 characters from the input may survive redaction.
func TestRedactNeverLeaksALongRun(t *testing.T) {
	secrets := []string{
		"AKIAIOSFODNN7EXAMPLE",
		"ghp_1234567890abcdefghijklmnopqrstuvwxyz01",
		"xoxb-1234567890-abcdefghijklmnop",
		strings.Repeat("x", 200),
	}
	for _, secret := range secrets {
		red := Redact(secret)
		for n := 9; n <= len(secret); n++ {
			for i := 0; i+n <= len(secret); i++ {
				if sub := secret[i : i+n]; strings.Contains(red, sub) {
					// The substring is deliberately not printed.
					t.Fatalf("a redaction leaked a %d-character run of its match", n)
				}
			}
		}
	}
}

// TestTextReportsBoundsThatSelectTheMatch covers the offsets an incremental
// gate depends on: it would discard uncommitted bytes from the match position,
// so bounds that were off by any amount would either leak the head of a
// credential or throw away cleared text.
func TestTextReportsBoundsThatSelectTheMatch(t *testing.T) {
	const text = "prefix AKIAIOSFODNN7EXAMPLE suffix"
	hits := Text(text, BuiltinRules(), false)
	if len(hits) != 1 {
		t.Fatalf("got %d hits, want 1", len(hits))
	}
	h := hits[0]
	if h.Start != 7 || h.End != 27 {
		t.Fatalf("bounds = [%d,%d), want [7,27)", h.Start, h.End)
	}
	if got := text[h.Start:h.End]; got != "AKIAIOSFODNN7EXAMPLE" {
		t.Fatalf("bounds select %q, not the match", got)
	}
	if h.Redacted != Redact(text[h.Start:h.End]) {
		t.Fatalf("Redacted = %q, not the redaction of the selected bytes", h.Redacted)
	}
}

// TestTextOrdersRulesThenEntropy pins the order the scanner's output is characterized
// against: rules in table order, matches in position order within a rule, and
// entropy hits last.
func TestTextOrdersRulesThenEntropy(t *testing.T) {
	// role-override is last in the table but matches first in the text, and
	// aws-access-key is first in the table but matches later. The trailing
	// token is the only one above the entropy threshold: AKIAIOSFODNN7EXAMPLE
	// measures ~3.82 bits/character and does not reach 4.0, which is worth
	// knowing — the heuristic does not fire on every credential.
	const text = "you are now a pirate holding AKIAIOSFODNN7EXAMPLE " +
		"aK9mQ2zR7vL4xN8wT1pJ5cF3bH6yU0abcXYZ12345"
	var got []string
	for _, h := range Text(text, BuiltinRules(), true) {
		got = append(got, h.Rule.Name)
	}
	want := []string{"secret/aws-access-key", "injection/role-override", EntropyRuleName}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("hit order = %v, want %v", got, want)
	}

	// Two matches of one rule come back in position order.
	twice := Text("AKIAIOSFODNN7EXAMPLE and ASIAIOSFODNN7EXAMPLE", BuiltinRules(), false)
	if len(twice) != 2 {
		t.Fatalf("got %d hits, want 2", len(twice))
	}
	if twice[0].Start >= twice[1].Start {
		t.Error("matches of one rule are not in position order")
	}
}

// TestUncompiledRuleIsSkipped covers the zero value. A Rule built by hand or
// decoded from JSON without going through LoadRules has no expression, and the
// matcher must skip it rather than panic — but Compiled() must say so, because
// a rule that silently matches nothing is a detector's worst failure.
func TestUncompiledRuleIsSkipped(t *testing.T) {
	raw := Rule{Name: "test/raw", Category: "test", Severity: "high", Pattern: "AKIA"}
	if raw.Compiled() {
		t.Fatal("a rule that never went through compilation reports itself compiled")
	}
	if hits := Text("AKIAIOSFODNN7EXAMPLE", []Rule{raw}, false); len(hits) != 0 {
		t.Fatalf("an uncompiled rule produced %d hits", len(hits))
	}
	for _, r := range BuiltinRules() {
		if !r.Compiled() {
			t.Errorf("built-in rule %s is not compiled", r.Name)
		}
	}
}

// TestBuiltinRulesAreWellFormed guards the table itself: a duplicate name would
// make an override ambiguous, and a rule with no pattern would match nothing
// while looking present in every listing.
func TestBuiltinRulesAreWellFormed(t *testing.T) {
	seen := map[string]bool{}
	for _, r := range BuiltinRules() {
		if r.Name == "" || r.Category == "" || r.Severity == "" || r.Pattern == "" {
			t.Errorf("rule %+v has an empty descriptive field", r.Name)
		}
		if seen[r.Name] {
			t.Errorf("duplicate built-in rule name %q", r.Name)
		}
		seen[r.Name] = true
		if r.Name == EntropyRuleName {
			t.Errorf("the entropy heuristic must not be in the pattern table: "+
				"it is enabled separately, so a caller disabling entropy would "+
				"still get %s hits", r.Name)
		}
	}
}

// TestLoadRulesOverridesInPlace covers the ordering half of merging, which the
// earlier test did not: an override must replace a built-in where it stands.
// Moving it to the end would reorder the output of every rule after it, and the
// output ordering is a pinned contract.
func TestLoadRulesOverridesInPlace(t *testing.T) {
	base := BuiltinRules()
	path := filepath.Join(t.TempDir(), "rules.json")
	extra := `[
		{"name":"secret/aws-access-key","category":"secret","severity":"low","pattern":"OVERRIDDEN"},
		{"name":"policy/no-foo","category":"policy","severity":"medium","pattern":"(?i)foo"}
	]`
	if err := os.WriteFile(path, []byte(extra), 0o600); err != nil {
		t.Fatal(err)
	}
	merged, err := LoadRules(path, base)
	if err != nil {
		t.Fatal(err)
	}
	if len(merged) != len(base)+1 {
		t.Fatalf("merged %d rules, want %d", len(merged), len(base)+1)
	}
	if merged[0].Name != base[0].Name {
		t.Fatalf("the overridden rule moved: first is %q, want %q", merged[0].Name, base[0].Name)
	}
	if merged[0].Severity != "low" || merged[0].Pattern != "OVERRIDDEN" {
		t.Fatalf("the override was not applied: %+v", merged[0])
	}
	if last := merged[len(merged)-1]; last.Name != "policy/no-foo" {
		t.Fatalf("a new rule did not append: last is %q", last.Name)
	}
	for i := 1; i < len(base); i++ {
		if merged[i].Name != base[i].Name {
			t.Fatalf("rule %d is %q, want %q: the merge reordered untouched rules",
				i, merged[i].Name, base[i].Name)
		}
	}
}

func TestLoadRulesNamesTheOffendingRule(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rules.json")
	bad := `[{"name":"policy/broken","category":"policy","severity":"medium","pattern":"(unterminated"}]`
	if err := os.WriteFile(path, []byte(bad), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadRules(path, BuiltinRules()); err == nil {
		t.Fatal("an invalid pattern was accepted")
	} else if !strings.Contains(err.Error(), "policy/broken") {
		t.Errorf("error %q does not name the offending rule", err)
	}
}

// TestEntropyIsGatedAndThresholded covers both halves of the heuristic: it is
// off unless asked for, and length alone is not enough to fire it.
func TestEntropyIsGatedAndThresholded(t *testing.T) {
	const high = "aK9mQ2zR7vL4xN8wT1pJ5cF3bH6yU0abcXYZ12345"
	low := strings.Repeat("a", 40)

	if hits := Text(high, nil, false); len(hits) != 0 {
		t.Fatalf("entropy fired with the heuristic disabled: %d hits", len(hits))
	}
	hits := Text(high, nil, true)
	if len(hits) != 1 || hits[0].Rule.Name != EntropyRuleName {
		t.Fatalf("hits = %+v, want one %s", hits, EntropyRuleName)
	}
	if hits[0].Rule.Severity != "low" {
		t.Errorf("entropy severity = %q, want low: it is a heuristic and must not "+
			"rank alongside a format-specific credential match", hits[0].Rule.Severity)
	}
	if got := Text(low, nil, true); len(got) != 0 {
		t.Errorf("a 40-character single-character run fired the heuristic: %+v", got)
	}
	// The length floor is 20, asserted from both sides. Twenty distinct
	// characters carry log2(20) = 4.32 bits each, so entropy is not what
	// decides these two cases — length is.
	const atFloor = "aB3dE5fG7hJ9kL1mN2pQ" // exactly 20
	if got := Text(atFloor, nil, true); len(got) != 1 {
		t.Errorf("a token at the 20-character floor produced %d hits, want 1", len(got))
	}
	if got := Text(atFloor[:19], nil, true); len(got) != 0 {
		t.Errorf("a 19-character token fired the heuristic: %+v", got)
	}
}

func TestShannonEntropy(t *testing.T) {
	if got := ShannonEntropy(""); got != 0 {
		t.Errorf("ShannonEntropy(empty) = %v, want 0", got)
	}
	if got := ShannonEntropy("aaaaaaaa"); got != 0 {
		t.Errorf("ShannonEntropy(all-same) = %v, want 0", got)
	}
	if got := ShannonEntropy("abcdefgh"); got != 3 {
		t.Errorf("ShannonEntropy(8 distinct) = %v, want 3", got)
	}
}

// TestShannonEntropyCountsRunesOverByteLength pins a known inconsistency rather
// than endorsing it: the sum is over runes while the divisor is the byte
// length, so a multibyte string reports a lower value than its true entropy.
//
// It is preserved because the scanner's output is characterized against it and
// the heuristic it feeds is report-only, so no destructive action depends on
// this number. Changing it is a deliberate act that must move the goldens too.
func TestShannonEntropyCountsRunesOverByteLength(t *testing.T) {
	const s = "ありがとう" // 5 distinct runes, 15 bytes
	got := ShannonEntropy(s)

	// Five equally likely symbols over a divisor of 15 bytes:
	// -5 * (1/15) * log2(1/15).
	const wantByteBased = 1.3023
	// What it would be if the divisor were the rune count: log2(5).
	const runeBased = 2.3219

	if diff := got - wantByteBased; diff > 0.001 || diff < -0.001 {
		t.Fatalf("ShannonEntropy(%q) = %v, want ~%v (rune counts over byte length)",
			s, got, wantByteBased)
	}
	if got >= runeBased-0.001 {
		t.Error("the value now reflects rune length; the goldens assume otherwise")
	}
}

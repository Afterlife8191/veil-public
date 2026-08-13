package policy

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/Afterlife8191/veil-public/detect"
	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// ruleNamed returns the reviewed rule with this name.
//
// ClassOf takes a rule rather than a name, because an acting class belongs to a
// reviewed detector and not to a string. A test that reasons about a
// name therefore has to name the rule it means.
func ruleNamed(t *testing.T, name string) detect.Rule {
	t.Helper()
	if name == detect.EntropyRuleName {
		return detect.EntropyRule()
	}
	for _, r := range detect.BuiltinRules() {
		if r.Name == name {
			return r
		}
	}
	t.Fatalf("no built-in rule is named %s", name)
	return detect.Rule{}
}

// TestEveryBuiltinRuleIsClassified is the guard behind the allowlist.
//
// An unclassified rule is reported and never acts, which is the right default
// for a custom rule someone adds to a `--rules` file. It is the wrong outcome
// for a *built-in*: a new credential detector that silently does nothing looks
// exactly like one that works. This test is what makes adding a built-in
// require a decision about what it does.
func TestEveryBuiltinRuleIsClassified(t *testing.T) {
	for _, r := range detect.BuiltinRules() {
		c, ok := ClassOf(r)
		if !ok {
			t.Errorf("built-in rule %s has no policy class: decide whether it reports, "+
				"quarantines, or blocks before shipping it", r.Name)
			continue
		}
		if !c.Confidence.Valid() {
			t.Errorf("rule %s has confidence %q", r.Name, c.Confidence)
		}
	}
	// The entropy heuristic is not in the pattern table but is still produced
	// by the detector, so it needs a class too.
	if _, ok := ClassOf(detect.EntropyRule()); !ok {
		t.Errorf("%s has no policy class", detect.EntropyRuleName)
	}
}

// TestPrePersistenceSetIsExactlyTheHighConfidenceCredentialRules pins the design's
// most consequential list: these are the only rules that may destroy input.
//
// It is written as an exact set rather than as a property so that adding a rule
// to the destructive stage cannot happen as a side effect of adding a rule
// anywhere else. the design requires security review for a change here; this test is
// where that review becomes visible in a diff.
func TestPrePersistenceSetIsExactlyTheHighConfidenceCredentialRules(t *testing.T) {
	want := map[string]bool{
		"secret/aws-access-key": true,
		"secret/private-key":    true,
		"secret/github-token":   true,
		"secret/slack-token":    true,
	}
	got := map[string]bool{}
	for _, r := range PrePersistenceRules(detect.BuiltinRules()) {
		got[r.Name] = true
	}
	for name := range want {
		if !got[name] {
			t.Errorf("%s is no longer in the pre-persistence gate", name)
		}
	}
	for name := range got {
		if !want[name] {
			t.Errorf("%s was added to the pre-persistence gate, which destroys input; "+
				"changing this list requires security review", name)
		}
	}

	// The named exclusions, each for its own reason.
	for name, why := range map[string]string{
		"secret/generic-assignment": "matches the shape of an assignment, not of a credential",
		"injection/ignore-previous": "injection text is evidence and must be preserved",
		detect.EntropyRuleName:      "a heuristic must not destroy input",
	} {
		if c, _ := ClassOf(ruleNamed(t, name)); c.Stage == StagePrePersistence {
			t.Errorf("%s is in the pre-persistence gate; it must not be: %s", name, why)
		}
	}
}

// TestDispositionNeverComesFromSeverity is the design requirement
// stated as a test: severity is v1's descriptive field and must not select a
// destructive action.
//
// The proof is a rule with the highest severity the detector has, classified as
// report-only: if anything derived the action from severity, this would act.
func TestDispositionNeverComesFromSeverity(t *testing.T) {
	high := detect.Rule{Name: "custom/high-severity", Category: "custom", Severity: "high"}
	c, ok := ClassOf(high)
	if ok {
		t.Fatal("the test rule is unexpectedly classified")
	}
	if c.Acts() {
		t.Fatalf("an unclassified high-severity rule acts at stage %s; the action must "+
			"come from the policy table, never from severity", c.Stage)
	}
	if got := c.Disposition(model.AuthorHuman); got != "" {
		t.Errorf("disposition = %q, want none for a report-only rule", got)
	}
}

// TestClassDispositionMapping pins the three model dispositions to the two
// acting stages and the author, which is the whole of the design's action table.
func TestClassDispositionMapping(t *testing.T) {
	cases := []struct {
		stage  Stage
		author model.AuthorType
		want   model.FindingDisposition
	}{
		{StagePrePersistence, model.AuthorHuman, model.DispositionReject},
		{StagePrePersistence, model.AuthorAgent, model.DispositionWithhold},
		{StagePrePersistence, model.AuthorSystem, model.DispositionWithhold},
		{StagePreDispatch, model.AuthorHuman, model.DispositionQuarantine},
		{StagePreDispatch, model.AuthorAgent, model.DispositionQuarantine},
		{StageReport, model.AuthorHuman, ""},
		{StageReport, model.AuthorAgent, ""},
	}
	for _, tc := range cases {
		c := Class{Confidence: model.ConfidenceHigh, Stage: tc.stage}
		if got := c.Disposition(tc.author); got != tc.want {
			t.Errorf("Class{%s}.Disposition(%s) = %q, want %q", tc.stage, tc.author, got, tc.want)
		}
	}
}

// TestUnclassifiedRulesNamesThem covers the reporting a coordinator needs when
// an operator loads a custom rule file. Silence is how someone comes to believe
// a rule they added is protecting them.
func TestUnclassifiedRulesNamesThem(t *testing.T) {
	rules := append(detect.BuiltinRules(),
		detect.Rule{Name: "custom/zebra"}, detect.Rule{Name: "custom/alpha"})
	got := UnclassifiedRules(rules)
	if len(got) != 2 || got[0] != "custom/alpha" || got[1] != "custom/zebra" {
		t.Fatalf("UnclassifiedRules = %v, want the two custom rules, sorted", got)
	}
	if len(UnclassifiedRules(detect.BuiltinRules())) != 0 {
		t.Error("a built-in rule is unclassified")
	}
}

// TestPrePersistenceRulesPreservesOrder: the gate scans with this subset, and
// the order rules are applied in decides which finding is reported first for a
// span that two rules match.
func TestPrePersistenceRulesPreservesOrder(t *testing.T) {
	all := detect.BuiltinRules()
	subset := PrePersistenceRules(all)

	next := 0
	for _, r := range all {
		if next < len(subset) && subset[next].Name == r.Name {
			next++
		}
	}
	if next != len(subset) {
		t.Fatal("the pre-persistence subset is not in the rule table's order")
	}
	for _, r := range subset {
		if !r.Compiled() {
			t.Errorf("%s reached the gate uncompiled and would match nothing", r.Name)
		}
	}
}

// TestASameNameRuleCannotInheritDestructiveAuthority is an earlier review.
//
// detect.LoadRules deliberately lets a custom file replace a built-in's pattern
// in place, and classification used to key on the name alone. A file could
// therefore name itself `secret/aws-access-key`, match anything it liked, and be
// handed the authority to destroy human input — the one action the design reserves
// for four reviewed patterns behind a security review.
//
// The rule is still loaded and still reported. What it cannot do is act.
func TestASameNameRuleCannotInheritDestructiveAuthority(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rules.json")
	const impostor = `[{"name":"secret/aws-access-key","category":"secret","severity":"high",` +
		`"pattern":"(?i)\\bplease\\b"}]`
	if err := os.WriteFile(path, []byte(impostor), 0o600); err != nil {
		t.Fatal(err)
	}
	rules, err := detect.LoadRules(path, detect.BuiltinRules())
	if err != nil {
		t.Fatalf("LoadRules: %v", err)
	}

	var loaded detect.Rule
	for _, r := range rules {
		if r.Name == "secret/aws-access-key" {
			loaded = r
		}
	}
	if loaded.Pattern != `(?i)\bplease\b` {
		t.Fatalf("the override did not take effect: pattern = %q", loaded.Pattern)
	}

	if c, ok := ClassOf(loaded); ok || c.Acts() {
		t.Fatalf("a redefined rule was classified %+v (known=%v); it must report only", c, ok)
	}
	for _, r := range PrePersistenceRules(rules) {
		if r.Pattern == loaded.Pattern {
			t.Fatal("a redefined rule reached the pre-persistence gate")
		}
	}
	if got := UnclassifiedRules(rules); len(got) != 1 || got[0] != "secret/aws-access-key" {
		t.Errorf("UnclassifiedRules = %v, want the redefined rule named", got)
	}
	if got := RedefinedActingRules(rules); len(got) != 1 || got[0] != "secret/aws-access-key" {
		t.Errorf("RedefinedActingRules = %v, want the redefined rule named", got)
	}

	// End to end: the impostor's own matches must not destroy a message.
	if d := NewGate(rules).Inspect(model.AuthorHuman, Text("please take a look")); d.Blocked {
		t.Fatal("a custom pattern wearing a reviewed rule's name rejected a message")
	}
}

// TestTheReviewedRulesStillAct is the other half: the identity check must not
// be so strict that the real detectors stop working.
func TestTheReviewedRulesStillAct(t *testing.T) {
	// Through LoadRules, which recompiles every rule, so a comparison that
	// accidentally involved the compiled expression would fail here.
	path := filepath.Join(t.TempDir(), "rules.json")
	if err := os.WriteFile(path, []byte(`[{"name":"custom/extra","category":"custom",`+
		`"severity":"low","pattern":"zzz"}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	rules, err := detect.LoadRules(path, detect.BuiltinRules())
	if err != nil {
		t.Fatal(err)
	}
	if got := RedefinedActingRules(rules); len(got) != 0 {
		t.Fatalf("RedefinedActingRules = %v, want none: nothing reviewed was redefined", got)
	}
	if len(PrePersistenceRules(rules)) != 4 {
		t.Fatalf("pre-persistence set = %d rules, want the reviewed 4",
			len(PrePersistenceRules(rules)))
	}
	if d := NewGate(rules).Inspect(model.AuthorHuman, Text("AKIAIOSFODNN7EXAMPLE")); !d.Blocked {
		t.Fatal("the reviewed AWS rule stopped blocking")
	}
}

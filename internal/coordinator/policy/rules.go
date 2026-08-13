// Package policy holds the v2 coordinator's content and routing decisions:
// which detector rules act on a message and how, which mentions become runnable
// work, and what priority that work carries.
//
// It composes internal/detect's rules with the metadata that turns a match into
// an action. That metadata lives here rather than beside the rules for one
// reason: v1 `scan` is
// detective and read-only, while these gates reject human input and withhold
// provider output. A severity shared between the two products cannot select a
// destructive action, so it does not: this package's own table does, and only
// for rules it names explicitly.
//
// The package holds no state and touches no database. Every decision is a pure
// function of its inputs, so the whole of it is testable without a store, and
// the plan's dependency direction — policy beside store, both below service —
// is a property of the imports rather than a convention.
package policy

import (
	"sort"

	"github.com/Afterlife8191/veil-public/detect"
	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// Stage is the point at which a rule's match is acted on.
//
// The two acting stages are the design's, and they differ in what they destroy. A
// pre-persistence hit means the content never reaches SQLite; a pre-dispatch
// hit means the content is stored verbatim and only the *work* it would create
// is held. Conflating them is how a medium-confidence heuristic ends up
// deleting a message.
type Stage string

const (
	// StageReport records a finding and does nothing else. This is where a
	// low-confidence heuristic belongs: it is worth telling an operator about
	// and worth nothing as a trigger.
	StageReport Stage = "report"
	// StagePrePersistence runs after size validation and before sequence
	// allocation. A human message that hits is rejected; an agent result that
	// hits is withheld behind a tombstone. Only high-confidence,
	// format-specific credential rules belong here, and the design requires
	// security review to add one.
	StagePrePersistence Stage = "pre-persistence"
	// StagePreDispatch runs after the message is stored. The text is kept
	// verbatim and every job the message creates is quarantined(policy), which
	// an owner may override with an audited reason.
	StagePreDispatch Stage = "pre-dispatch"
)

// Class is the v2 metadata for one detector rule.
type Class struct {
	// Confidence is how certain the match is, recorded on every finding.
	Confidence model.FindingConfidence
	// Stage is what acts on the match. It is stated per rule; nothing derives
	// it from Confidence, because "high confidence" and "safe to destroy input
	// over" are different claims.
	Stage Stage
}

// Disposition is the finding disposition this class produces for an author.
//
// The stage decides whether anything is destroyed; the author decides which
// form that takes. A human can be told to resubmit, so their message is
// rejected outright. An agent's turn cannot be re-asked without re-running it,
// and its output may be the only record of work already done, so the result is
// withheld behind a tombstone instead.
func (c Class) Disposition(author model.AuthorType) model.FindingDisposition {
	switch c.Stage {
	case StagePrePersistence:
		if author == model.AuthorHuman {
			return model.DispositionReject
		}
		return model.DispositionWithhold
	case StagePreDispatch:
		return model.DispositionQuarantine
	default:
		return ""
	}
}

// Acts reports whether a hit on this class changes what happens to the message
// or its jobs, as opposed to only being recorded.
func (c Class) Acts() bool { return c.Stage == StagePrePersistence || c.Stage == StagePreDispatch }

// classes is the explicit classification of every built-in rule.
//
// It is an allowlist in both directions. A rule absent from this table is
// reported and never acts, so a custom `--rules` entry cannot start rejecting
// messages by existing; and a *built-in* absent from it fails
// TestEveryBuiltinRuleIsClassified, so a new detector cannot be added without
// someone deciding what it does.
//
// The pre-persistence set is exactly the design's: high-confidence, format-specific
// credential rules. `secret/generic-assignment` is deliberately excluded — it
// matches on the shape of an assignment rather than the shape of a credential,
// and a gate that destroys input on it would reject a message discussing
// configuration. Every injection rule is excluded for the same reason in the
// other direction: injection text is evidence, and evidence that deletes itself
// is worthless.
var classes = map[string]Class{
	"secret/aws-access-key": {model.ConfidenceHigh, StagePrePersistence},
	"secret/private-key":    {model.ConfidenceHigh, StagePrePersistence},
	"secret/github-token":   {model.ConfidenceHigh, StagePrePersistence},
	"secret/slack-token":    {model.ConfidenceHigh, StagePrePersistence},

	"secret/generic-assignment": {model.ConfidenceMedium, StagePreDispatch},

	"injection/ignore-previous": {model.ConfidenceMedium, StagePreDispatch},
	"injection/disregard-above": {model.ConfidenceMedium, StagePreDispatch},
	"injection/reveal-prompt":   {model.ConfidenceMedium, StagePreDispatch},
	"injection/role-override":   {model.ConfidenceMedium, StagePreDispatch},

	// The entropy heuristic fires on base64 payloads and on ordinary prose
	// often enough that quarantining work over it would train an operator to
	// override without reading. the design excludes it from the pre-persistence
	// gate; excluding it from quarantine as well is this package's decision,
	// recorded in the design.
	detect.EntropyRuleName: {model.ConfidenceLow, StageReport},
}

// reviewed is the identity of every rule this table names, taken from the
// detector's own definitions rather than restated here.
//
// The table above keys on a name, and a name is caller-controlled:
// detect.LoadRules lets a custom file replace a built-in's pattern in place and
// keep the name. Without this map, `secret/aws-access-key` would mean "the
// reviewed AWS credential detector" to the classifier and "whatever the operator
// last wrote" to the matcher, and an arbitrary pattern would inherit the
// authority to destroy human input.
var reviewed = func() map[string]detect.Rule {
	builtins := detect.BuiltinRules()
	m := make(map[string]detect.Rule, len(builtins)+1)
	for _, r := range builtins {
		m[r.Name] = r
	}
	m[detect.EntropyRuleName] = detect.EntropyRule()
	return m
}()

// isReviewed reports whether r is the rule this package classified, and not
// something else wearing its name.
//
// Every field a finding carries or a match depends on participates. The
// compiled expression is deliberately not compared: two compilations of one
// pattern are different pointers, and the pattern string is what was reviewed.
func isReviewed(r detect.Rule) bool {
	b, ok := reviewed[r.Name]
	return ok && r.Category == b.Category && r.Severity == b.Severity && r.Pattern == b.Pattern
}

// unclassified is what a rule with no decision behind it gets: reported, never
// acted on.
var unclassified = Class{Confidence: model.ConfidenceLow, Stage: StageReport}

// ClassOf returns a rule's classification, and whether it has one.
//
// An unclassified rule is reported, never acted on. The caller that needs to
// know the difference — a daemon warning about a custom rule file — gets it
// from the second return value rather than from a zero value that looks like a
// decision.
//
// Classification takes the whole rule rather than its name because an acting
// class is granted to a *reviewed* detector, not to a string. A rule that
// carries a table name with a pattern nobody reviewed is unclassified, which
// fails closed: it still reports, and it cannot reject, withhold, or quarantine.
func ClassOf(rule detect.Rule) (Class, bool) {
	c, ok := classes[rule.Name]
	if !ok {
		return unclassified, false
	}
	if c.Acts() && !isReviewed(rule) {
		return unclassified, false
	}
	return c, true
}

// UnclassifiedRules returns the names of rules that only ever report, sorted.
//
// It exists so a coordinator loading a custom rule set can say plainly which
// rules will only ever be reported. Silence there is how an operator comes to
// believe a rule they added is protecting them. A redefined acting built-in is
// named here too, for the same reason: it is the case where the belief is
// strongest and most wrong.
func UnclassifiedRules(rules []detect.Rule) []string {
	var out []string
	for _, r := range rules {
		if _, ok := ClassOf(r); !ok {
			out = append(out, r.Name)
		}
	}
	sort.Strings(out)
	return out
}

// RedefinedActingRules returns the names of rules that reuse an acting
// built-in's name while differing from it, sorted.
//
// ClassOf already refuses these an acting class, so nothing depends on this for
// safety. It exists so the refusal can be *stated* rather than inferred from a
// rule that quietly stopped working: an operator who overrode
// `secret/aws-access-key` meant to change what the gate blocks, and demoting
// their rule to report-only without saying so leaves them believing the gate is
// theirs. service.New refuses such a rule set outright.
func RedefinedActingRules(rules []detect.Rule) []string {
	var out []string
	for _, r := range rules {
		if c, ok := classes[r.Name]; ok && c.Acts() && !isReviewed(r) {
			out = append(out, r.Name)
		}
	}
	sort.Strings(out)
	return out
}

// PrePersistenceRules returns the subset of rules whose hits are acted on
// before anything is written, in the order they were given.
//
// The gate scans with this subset rather than filtering results afterwards.
// Scanning everything and discarding is the shape in which a medium-confidence
// match reaches a code path that thinks it is holding a credential.
func PrePersistenceRules(rules []detect.Rule) []detect.Rule {
	var out []detect.Rule
	for _, r := range rules {
		if c, _ := ClassOf(r); c.Stage == StagePrePersistence {
			out = append(out, r)
		}
	}
	return out
}

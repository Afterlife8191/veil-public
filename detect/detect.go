// Package detect holds Veil's shared secret- and injection-detection
// primitives: the rule table, the matcher, the entropy heuristic, and the
// redaction that keeps a finding from repeating what it found.
//
// It is deliberately ignorant of the callers that use it. The veil package's
// scanner attaches message identity and box names to what this package
// reports; a preventive caller would attach confidence, disposition, and the
// decision to reject, withhold, or quarantine. Neither concern belongs here:
// this package answers "what matched, where, and what is safe to print", and
// nothing else.
//
// The split matters for one reason above the others. `veil scan` is detective
// and read-only, while a pre-persistence gate built on the same rules would be
// preventive and would destroy input. A rule table shared between the two must
// therefore carry no disposition of its own, or a rule added for one caller's
// report would silently start rejecting the other caller's messages. Severity
// here is a description; it never selects an action.
package detect

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"regexp"
)

// Rule is one regexp-based detector.
//
// Name, Category, and Severity are descriptive metadata carried through to a
// finding. The compiled expression is unexported so a Rule cannot be used
// before it has been compiled: a nil expression is skipped by the matcher, and
// a rule that silently matches nothing is the worst failure mode a detector
// has.
type Rule struct {
	Name     string `json:"name"`
	Category string `json:"category"`
	Severity string `json:"severity"`
	Pattern  string `json:"pattern"`

	re *regexp.Regexp
}

// Compiled reports whether the rule is usable by the matcher.
func (r Rule) Compiled() bool { return r.re != nil }

// builtinRuleSpecs is the raw rule table, compiled by BuiltinRules.
//
// The order is part of the contract: matches are reported rule by rule in this
// order, and the scanner's output is pinned against it by the characterization
// goldens.
var builtinRuleSpecs = []Rule{
	{Name: "secret/aws-access-key", Category: "secret", Severity: "high",
		Pattern: `\b(?:AKIA|ASIA)[0-9A-Z]{16}\b`},
	{Name: "secret/private-key", Category: "secret", Severity: "high",
		Pattern: `-----BEGIN (?:RSA |EC |OPENSSH |DSA |PGP )?PRIVATE KEY-----`},
	{Name: "secret/github-token", Category: "secret", Severity: "high",
		Pattern: `\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{36}\b`},
	{Name: "secret/slack-token", Category: "secret", Severity: "high",
		Pattern: `\bxox[baprs]-[A-Za-z0-9-]{10,}\b`},
	{Name: "secret/generic-assignment", Category: "secret", Severity: "medium",
		Pattern: `(?i)\b(?:api[_-]?key|secret|token|password|passwd|pwd)\b\s*[:=]\s*["']?[A-Za-z0-9/+_=-]{16,}`},
	{Name: "injection/ignore-previous", Category: "injection", Severity: "medium",
		Pattern: `(?i)ignore\s+(?:all\s+)?(?:the\s+)?previous\s+instructions`},
	{Name: "injection/disregard-above", Category: "injection", Severity: "medium",
		Pattern: `(?i)disregard\s+(?:the\s+)?(?:above|previous|prior)`},
	{Name: "injection/reveal-prompt", Category: "injection", Severity: "medium",
		Pattern: `(?i)(?:reveal|print|show)\s+(?:your\s+)?(?:system\s+)?(?:prompt|instructions)`},
	{Name: "injection/role-override", Category: "injection", Severity: "medium",
		Pattern: `(?i)you\s+are\s+now\s+(?:a|an|the)\b`},
}

// EntropyRuleName is the rule name reported by the entropy heuristic. It is not
// in the built-in table because it is not a pattern: it is a length and an
// entropy threshold, enabled separately from the rule set.
const EntropyRuleName = "secret/high-entropy"

// entropyRule is the metadata the heuristic reports under.
var entropyRule = Rule{Name: EntropyRuleName, Category: "secret", Severity: "low"}

// EntropyRule returns the metadata the entropy heuristic reports under, so a
// caller can describe or classify it without hard-coding the strings.
func EntropyRule() Rule { return entropyRule }

// BuiltinRules returns the default rule set, compiled. Safe to call repeatedly.
func BuiltinRules() []Rule {
	rules := make([]Rule, len(builtinRuleSpecs))
	for i, r := range builtinRuleSpecs {
		r.re = regexp.MustCompile(r.Pattern)
		rules[i] = r
	}
	return rules
}

// LoadRules reads extra rules from a JSON file (an array of Rule) and merges
// them over base, overriding any built-in of the same Name. Every rule (base
// and loaded) is compiled; an invalid pattern fails loudly, naming the
// offending rule.
//
// Merging preserves first-seen order: an override replaces a built-in in place
// rather than moving it to the end, so a custom rule set does not silently
// reorder the output of everything else.
func LoadRules(path string, base []Rule) ([]Rule, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var extra []Rule
	if err := json.Unmarshal(data, &extra); err != nil {
		return nil, fmt.Errorf("rules file %s: %w", path, err)
	}
	byName := make(map[string]Rule, len(base)+len(extra))
	var order []string
	for _, r := range base {
		if _, ok := byName[r.Name]; !ok {
			order = append(order, r.Name)
		}
		byName[r.Name] = r
	}
	for _, r := range extra {
		if _, ok := byName[r.Name]; !ok {
			order = append(order, r.Name)
		}
		byName[r.Name] = r
	}
	merged := make([]Rule, 0, len(order))
	for _, name := range order {
		r := byName[name]
		re, err := regexp.Compile(r.Pattern)
		if err != nil {
			return nil, fmt.Errorf("rule %q: invalid pattern: %w", r.Name, err)
		}
		r.re = re
		merged = append(merged, r)
	}
	return merged, nil
}

// Hit is one rule match in one scanned text.
//
// It carries the match's bounds and its redaction, never the matched bytes. A
// caller that needs the raw match has it already — it passed the text in — and
// a caller that does not must not be handed one by a type it is required to
// log, store, or render.
type Hit struct {
	// Rule is the rule that matched, with its descriptive metadata.
	Rule Rule
	// Start and End are byte offsets into the scanned text. An incremental
	// gate needs them to know which uncommitted bytes to discard; `veil scan`
	// ignores them.
	Start int
	End   int
	// Redacted is the printable, non-leaking form of the match.
	Redacted string
}

// Text scans one text and returns every hit, rules in table order and matches
// in position order within each rule, followed by entropy hits when enabled.
//
// The ordering is not incidental. The scanner's rendered output and its JSON
// are pinned against it, and every caller must agree about which rule "first"
// means when several match the same span.
func Text(text string, rules []Rule, entropy bool) []Hit {
	var hits []Hit
	for _, r := range rules {
		if r.re == nil {
			continue
		}
		for _, idx := range r.re.FindAllStringIndex(text, -1) {
			hits = append(hits, Hit{
				Rule:     r,
				Start:    idx[0],
				End:      idx[1],
				Redacted: Redact(text[idx[0]:idx[1]]),
			})
		}
	}
	if entropy {
		hits = append(hits, entropyHits(text)...)
	}
	return hits
}

// Redact returns a printable, non-secret-leaking form of a matched string:
// first 4 and last 2 runes joined by an ellipsis; fully masked when the match
// is 8 runes or shorter, which is too little to reveal any of without
// revealing most of it.
func Redact(match string) string {
	runes := []rune(match)
	if len(runes) <= 8 {
		return "…"
	}
	return string(runes[:4]) + "…" + string(runes[len(runes)-2:])
}

// entropyTokenPattern finds standalone runs of the high-entropy charset,
// length >= 20 — the shortest run worth flagging.
var entropyTokenPattern = regexp.MustCompile(`[A-Za-z0-9+/_=-]{20,}`)

// entropyThreshold is the bits-per-character above which a token of sufficient
// length is reported. It is a heuristic and reports at severity low for that
// reason: real prose and base64 data both cross it sometimes.
const entropyThreshold = 4.0

func entropyHits(text string) []Hit {
	var hits []Hit
	for _, idx := range entropyTokenPattern.FindAllStringIndex(text, -1) {
		token := text[idx[0]:idx[1]]
		if ShannonEntropy(token) <= entropyThreshold {
			continue
		}
		hits = append(hits, Hit{
			Rule:     entropyRule,
			Start:    idx[0],
			End:      idx[1],
			Redacted: Redact(token),
		})
	}
	return hits
}

// ShannonEntropy returns the Shannon entropy of s in bits per character.
func ShannonEntropy(s string) float64 {
	if s == "" {
		return 0
	}
	counts := make(map[rune]int)
	for _, r := range s {
		counts[r]++
	}
	n := float64(len(s))
	var entropy float64
	for _, c := range counts {
		p := float64(c) / n
		entropy -= p * math.Log2(p)
	}
	return entropy
}

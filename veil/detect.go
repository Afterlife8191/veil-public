package veil

import (
	"fmt"
	"sort"
	"strings"

	"github.com/Afterlife8191/veil-public/detect"
)

// The detector core — the rule table, the matcher, the entropy heuristic, and
// redaction — lives in the detect package so it can be shared. What stays here
// is the scanner's own shape: a Finding carries message and box identity, and
// `veil scan` renders and sorts findings its own way. The split sits behind
// characterization goldens (detect_characterization_test.go) precisely because
// scan's output must not change when the core is shared.
//
// A preventive caller would not reuse this file. It would attach its own
// confidence and disposition metadata to the same rules, because `veil scan`
// is detective and read-only while a pre-persistence gate destroys input; a
// severity that meant "reject" in one caller and "report" in the other would
// be one field doing two jobs.

// Finding is one redacted detector hit. The raw match is never stored here —
// only detect.Redact's output, which is safe to print to a terminal or a
// --json pipe.
type Finding struct {
	MsgID    string `json:"msg_id"`
	Box      string `json:"box"`
	Rule     string `json:"rule"`
	Category string `json:"category"`
	Severity string `json:"severity"`
	Location string `json:"location"`
	Redacted string `json:"redacted"`
}

// Rule is one regexp-based detector. It is the shared type: `--rules` files
// parse into it, and every caller reads the same table.
type Rule = detect.Rule

// BuiltinRules returns the default rule set, compiled. Safe to call repeatedly.
func BuiltinRules() []Rule { return detect.BuiltinRules() }

// LoadRules reads extra rules from a JSON file (an array of Rule) and merges
// them over base, overriding any built-in of the same Name. An invalid pattern
// fails loudly, naming the offending rule.
func LoadRules(path string, base []Rule) ([]Rule, error) { return detect.LoadRules(path, base) }

// redact is this package's spelling of detect.Redact.
func redact(match string) string { return detect.Redact(match) }

// shannonEntropy is this package's spelling of detect.ShannonEntropy.
func shannonEntropy(s string) float64 { return detect.ShannonEntropy(s) }

// Detect runs every rule over one message's frontmatter values and body lines,
// returning redacted findings. entropy enables the high-entropy standalone-token
// heuristic, which is independent of the rule set.
//
// Scanning frontmatter values and body lines separately is what gives a finding
// its location, and the location is most of a finding's usefulness: "somewhere
// in this message" does not tell a reader where to look.
func Detect(it Item, meta Meta, body string, rules []Rule, entropy bool) []Finding {
	var findings []Finding
	for _, kv := range meta.ordered() {
		key, val := kv[0], kv[1]
		if val == "" {
			continue
		}
		findings = append(findings, findingsFrom(it, "frontmatter:"+key, val, rules, entropy)...)
	}
	for i, line := range strings.Split(body, "\n") {
		findings = append(findings,
			findingsFrom(it, fmt.Sprintf("body:L%d", i+1), line, rules, entropy)...)
	}
	return findings
}

// findingsFrom scans one text and labels each hit with the item and location.
func findingsFrom(it Item, loc, text string, rules []Rule, entropy bool) []Finding {
	hits := detect.Text(text, rules, entropy)
	if len(hits) == 0 {
		return nil
	}
	findings := make([]Finding, 0, len(hits))
	for _, h := range hits {
		findings = append(findings, Finding{
			MsgID: it.ID, Box: it.Box, Rule: h.Rule.Name, Category: h.Rule.Category,
			Severity: h.Rule.Severity, Location: loc, Redacted: h.Redacted,
		})
	}
	return findings
}

// sortFindings orders findings by severity (high->low) then MsgID, for
// deterministic output across human render, --json, and watch deltas.
func sortFindings(findings []Finding) {
	rank := map[string]int{"high": 0, "medium": 1, "low": 2}
	sort.SliceStable(findings, func(i, j int) bool {
		ri, rj := rank[findings[i].Severity], rank[findings[j].Severity]
		if ri != rj {
			return ri < rj
		}
		return findings[i].MsgID < findings[j].MsgID
	})
}

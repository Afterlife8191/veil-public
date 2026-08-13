package policy

import (
	"fmt"
	"strings"

	"github.com/Afterlife8191/veil-public/detect"
	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// ErrBlocked reports content the pre-persistence gate refused. It carries the
// redacted finding and never the match.
var ErrBlocked = fmt.Errorf("blocked by the pre-persistence secret gate")

// Finding is a policy finding: the content-derived part of a model.Finding.
//
// It exists so this package can report what it found without minting IDs or
// knowing which message, job, or attempt the caller will attach it to. Every
// field is safe to log, render, and store — which is the point, since a caller
// holding one has no way to obtain the match from it.
type Finding struct {
	Category    string
	Rule        string
	Confidence  model.FindingConfidence
	Disposition model.FindingDisposition
	// Location is a bounded locator: a field name, or a line number. It is
	// derived from position alone and never from matched bytes.
	Location string
	// Redacted is detect.Redact's output for the match.
	Redacted string
}

// Record converts the finding into the storable record, given its scope.
func (f Finding) Record(channelID, messageID model.ID) model.Finding {
	return model.Finding{
		ID:              model.NewID(),
		ChannelID:       channelID,
		MessageID:       messageID,
		Category:        f.Category,
		Rule:            f.Rule,
		Confidence:      f.Confidence,
		Disposition:     f.Disposition,
		Location:        f.Location,
		RedactedSnippet: f.Redacted,
	}
}

// Gate is the two-stage content scanner of the design.
//
// One value serves every channel: it holds a compiled rule set and no per-call
// state, so it is safe for concurrent use.
type Gate struct {
	all            []detect.Rule
	prePersistence []detect.Rule
}

// NewGate builds a gate over a compiled rule set.
//
// The pre-persistence subset is computed once, here, rather than at each call.
// That is not an optimisation: it means the destructive scan is defined by a
// list assembled in one place, which is what makes "only these rules can reject
// a message" reviewable.
func NewGate(rules []detect.Rule) *Gate {
	return &Gate{all: rules, prePersistence: PrePersistenceRules(rules)}
}

// Decision is what the gate concluded about one piece of content.
type Decision struct {
	// Blocked reports a pre-persistence hit: the content must not be written.
	// For human input the message is rejected; for agent output it is replaced
	// by a tombstone.
	Blocked bool
	// Quarantine reports a pre-dispatch hit: the content is stored verbatim
	// and every job it would create is quarantined(policy).
	Quarantine bool
	// Findings are every hit, redacted. On a blocked decision only the
	// blocking findings are present: see Inspect.
	Findings []Finding
}

// Reason is a short, redacted explanation suitable for an error message, an
// audit event, or a tombstone body. It never contains matched bytes.
func (d Decision) Reason() string {
	if len(d.Findings) == 0 {
		return ""
	}
	parts := make([]string, 0, len(d.Findings))
	for _, f := range d.Findings {
		parts = append(parts, fmt.Sprintf("%s at %s (%s)", f.Rule, f.Location, f.Redacted))
	}
	return strings.Join(parts, "; ")
}

// Inspect scans content authored by author and decides what happens to it.
//
// The order is the security property. The pre-persistence scan runs first and
// alone: when it hits, the function returns immediately with only those
// findings and never runs the second scan. A blocked message's remaining
// content is not analysed, not described, and not reported on, because every
// additional finding about content that must not exist is another line of
// description of it.
//
// A blocked decision is deliberately not accompanied by the quarantine verdict
// it might also have earned. There is nothing left to quarantine: no message is
// stored and no job is created.
func (g *Gate) Inspect(author model.AuthorType, content Content) Decision {
	if blocking := g.scan(content, g.prePersistence, author); len(blocking) > 0 {
		return Decision{Blocked: true, Findings: blocking}
	}

	all := g.scan(content, g.all, author)
	d := Decision{Findings: all}
	for _, f := range all {
		// The disposition is the classification already applied to this hit,
		// so reading it here cannot disagree with what the finding records.
		// Re-deriving the class from the rule *name* could: a name is
		// caller-controlled, and only the matched rule itself proves which
		// detector fired.
		if f.Disposition == model.DispositionQuarantine {
			d.Quarantine = true
			break
		}
	}
	return d
}

// scan applies rules to every field of the content and labels each hit.
func (g *Gate) scan(content Content, rules []detect.Rule, author model.AuthorType) []Finding {
	if len(rules) == 0 {
		return nil
	}
	var out []Finding
	for _, part := range content.parts() {
		for _, h := range detect.Text(part.text, rules, false) {
			c, _ := ClassOf(h.Rule)
			out = append(out, Finding{
				Category:    h.Rule.Category,
				Rule:        h.Rule.Name,
				Confidence:  c.Confidence,
				Disposition: c.Disposition(author),
				Location:    part.locate(part.text, h.Start),
				Redacted:    h.Redacted,
			})
		}
	}
	return out
}

// Content is one piece of scannable material with its structure preserved.
//
// The body is scanned as a whole rather than line by line, because a
// credential split across a line break is still a credential; the location is
// derived from the match offset afterwards. v1 scans per line and reports
// per line, which its goldens pin — this is a different product with a
// different requirement, and sharing the rule set does not mean sharing the
// traversal.
type Content struct {
	// Body is the message text.
	Body string
	// Fields are named non-body values scanned as complete bounded values:
	// a task string, a reason, an instruction snapshot.
	Fields []Field
}

// Field is one named value scanned alongside a body.
type Field struct {
	Name  string
	Value string
}

// Text builds Content for a bare string.
func Text(s string) Content { return Content{Body: s} }

type contentPart struct {
	text   string
	locate func(text string, offset int) string
}

func (c Content) parts() []contentPart {
	parts := make([]contentPart, 0, len(c.Fields)+1)
	for _, f := range c.Fields {
		name := f.Name
		parts = append(parts, contentPart{
			text:   f.Value,
			locate: func(string, int) string { return "field:" + name },
		})
	}
	if c.Body != "" {
		parts = append(parts, contentPart{text: c.Body, locate: bodyLocation})
	}
	return parts
}

// bodyLocation renders a match offset as a line number.
//
// A line number is a locator; a byte offset would also be one, but a reader
// looking for what was flagged counts lines, not bytes. Neither reveals
// content, which is the requirement (the design: "Location is a bounded,
// control-escaped locator ... never raw matched bytes").
func bodyLocation(text string, offset int) string {
	if offset < 0 || offset > len(text) {
		return "body"
	}
	return fmt.Sprintf("body:L%d", strings.Count(text[:offset], "\n")+1)
}

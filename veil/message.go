package veil

import (
	"crypto/rand"
	"fmt"
	"regexp"
	"strings"
	"time"
)

// Message types and priorities.
var (
	Types      = []string{"handoff", "request", "fyi", "blocker", "review", "response"}
	Priorities = []string{"urgent", "normal"}
)

// Meta is the frontmatter of a message. Fields are single-line values.
type Meta struct {
	From     string
	To       string
	Type     string
	Re       string
	Priority string
	Thread   string
	Created  string
}

// ordered returns the frontmatter keys in emit order paired with their values.
func (m Meta) ordered() [][2]string {
	return [][2]string{
		{"from", m.From},
		{"to", m.To},
		{"type", m.Type},
		{"re", m.Re},
		{"priority", m.Priority},
		{"thread", m.Thread},
		{"created", m.Created},
	}
}

// BuildMessage renders a message file: frontmatter (omitting empty fields) then
// the body, newline-terminated.
func BuildMessage(m Meta, body string) string {
	var b strings.Builder
	b.WriteString("---\n")
	for _, kv := range m.ordered() {
		if kv[1] != "" {
			fmt.Fprintf(&b, "%s: %s\n", kv[0], kv[1])
		}
	}
	b.WriteString("---\n\n")
	b.WriteString(strings.TrimRight(body, "\n"))
	b.WriteString("\n")
	return b.String()
}

// ParseMessage splits a message file into its frontmatter and body. The opening
// and closing fences must each be a line that is exactly "---" (CRLF tolerated).
// A file whose fences do not match is treated as an empty Meta and all-body, so
// a hand-edited body line like "---not-a-fence" cannot terminate parsing early.
func ParseMessage(text string) (Meta, string) {
	var m Meta
	rest, ok := strings.CutPrefix(text, "---\n")
	if !ok {
		if rest, ok = strings.CutPrefix(text, "---\r\n"); !ok {
			return m, text
		}
	}
	// Consume header lines until a line that is exactly "---".
	var header strings.Builder
	consumed := 0
	found := false
	for _, line := range strings.SplitAfter(rest, "\n") {
		if line == "" {
			break // reached end without a closing fence
		}
		consumed += len(line)
		if trimmed := strings.TrimRight(line, "\r\n"); trimmed == "---" {
			found = true
			break
		}
		header.WriteString(line)
	}
	if !found {
		return m, text
	}
	body := strings.TrimLeft(rest[consumed:], "\r\n")
	for _, line := range strings.Split(strings.TrimRight(header.String(), "\n"), "\n") {
		key, val, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		setMeta(&m, strings.TrimSpace(key), strings.TrimSpace(val))
	}
	return m, body
}

func setMeta(m *Meta, key, val string) {
	switch strings.ToLower(key) {
	case "from":
		m.From = val
	case "to":
		m.To = val
	case "type":
		m.Type = val
	case "re":
		m.Re = val
	case "priority":
		m.Priority = val
	case "thread":
		m.Thread = val
	case "created":
		m.Created = val
	}
}

var nonAlnum = regexp.MustCompile(`[^a-z0-9]+`)

// Slugify reduces s to a lowercase, hyphen-separated slug bounded by maxLen.
func Slugify(s string, maxLen int) string {
	s = nonAlnum.ReplaceAllString(strings.ToLower(s), "-")
	s = strings.Trim(s, "-")
	if len(s) > maxLen {
		s = strings.Trim(s[:maxLen], "-")
	}
	if s == "" {
		return "msg"
	}
	return s
}

const suffixAlphabet = "abcdefghijklmnopqrstuvwxyz0123456789"

// randSuffix returns n random alphanumeric characters for filename uniqueness.
func randSuffix(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		// crypto/rand failure is not recoverable here; fall back to time.
		return fmt.Sprintf("%0*x", n, time.Now().UnixNano())[:n]
	}
	for i := range b {
		b[i] = suffixAlphabet[int(b[i])%len(suffixAlphabet)]
	}
	return string(b)
}

// Filename builds a message filename that sorts chronologically:
// <YYYYMMDD-HHMMSS>-<rand>_<from>_<type>_<slug>.md
func Filename(from, typ, slug string, t time.Time) string {
	stamp := t.Format("20060102-150405")
	return fmt.Sprintf("%s-%s_%s_%s_%s.md", stamp, randSuffix(4), from, typ, slug)
}

// IDFromName strips the .md suffix to yield a message id.
func IDFromName(name string) string {
	return strings.TrimSuffix(name, ".md")
}

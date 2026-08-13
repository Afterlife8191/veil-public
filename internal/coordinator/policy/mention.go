package policy

import (
	"strings"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// ParseMentions extracts `@role` shorthand from human message text, ignoring
// anything inside a code span or a fenced code block.
//
// The exclusion is not cosmetic. A message pasting a shell transcript, a config
// file, or another agent's output would otherwise dispatch work for every role
// name that happens to appear in it — and the most likely thing to appear in a
// pasted transcript is exactly a Veil mention. Code fencing is how a human says
// "this is quoted material", so it is how they say "do not route this".
//
// Roles are returned in first-appearance order, deduplicated. the design rejects a
// message that targets a role twice, but two spellings of the same intent in
// prose are one intent: the duplicate that matters is one supplied twice
// through the structured API, which ResolveMentions refuses.
//
// This is shorthand for human input only. An agent's mentions arrive as a
// structured list from its provider-enforced result schema and are never
// reparsed out of prose, because a coordinator that reads routing out of
// agent text is a coordinator an agent can talk into anything.
func ParseMentions(body string) []model.Name {
	var (
		out  []model.Name
		seen = map[model.Name]bool{}
	)
	for _, text := range routableSpans(body) {
		for _, name := range mentionsIn(text) {
			if seen[name] {
				continue
			}
			seen[name] = true
			out = append(out, name)
		}
	}
	return out
}

// routableSpans returns the parts of body outside fenced blocks and code spans.
func routableSpans(body string) []string {
	var out []string
	for _, line := range unfencedLines(body) {
		out = append(out, outsideCodeSpans(line)...)
	}
	return out
}

// unfencedLines returns the lines of body that are not inside a fenced block.
//
// A fence is three or more backticks or tildes at the start of a line, after up
// to three spaces of indentation, as CommonMark defines it. The closing fence
// must use the same character and be at least as long as the opening one, so a
// ``` inside a ~~~~ block does not end it.
//
// An unclosed fence swallows the rest of the message. That is the correct
// reading — the author opened a code block and never closed it, so everything
// after is code — and it is also the safe one: the failure mode is a mention
// that does not dispatch, which the author sees immediately, rather than one
// that dispatches from inside quoted material.
func unfencedLines(body string) []string {
	var (
		out       []string
		fenceChar byte
		fenceLen  int
	)
	for _, line := range strings.Split(body, "\n") {
		char, length, ok := fenceMarker(line)
		switch {
		case fenceLen == 0 && ok:
			// Opening fence: the line itself is not routable, and neither is
			// anything up to the close.
			fenceChar, fenceLen = char, length
		case fenceLen > 0 && ok && char == fenceChar && length >= fenceLen:
			fenceChar, fenceLen = 0, 0
		case fenceLen == 0:
			out = append(out, line)
		}
	}
	return out
}

// fenceMarker reports whether a line opens or closes a fenced block, and with
// what.
func fenceMarker(line string) (char byte, length int, ok bool) {
	trimmed := strings.TrimLeft(line, " ")
	// More than three spaces of indentation makes it an indented code block's
	// content rather than a fence.
	if len(line)-len(trimmed) > 3 || trimmed == "" {
		return 0, 0, false
	}
	c := trimmed[0]
	if c != '`' && c != '~' {
		return 0, 0, false
	}
	n := 0
	for n < len(trimmed) && trimmed[n] == c {
		n++
	}
	if n < 3 {
		return 0, 0, false
	}
	return c, n, true
}

// outsideCodeSpans splits a line into the runs that are not inside backtick
// code spans.
//
// A span opens on a run of backticks and closes on the next run of exactly the
// same length, which is CommonMark's rule. It is why a single-backtick span
// hides a mention, and why a double-backtick span may contain a lone backtick
// without ending early. An unclosed run is not a span: the backticks are
// literal text, and a mention after them still routes.
func outsideCodeSpans(line string) []string {
	var (
		out   []string
		plain strings.Builder
	)
	for i := 0; i < len(line); {
		if line[i] != '`' {
			plain.WriteByte(line[i])
			i++
			continue
		}
		open := backtickRun(line, i)
		if closeAt := findRun(line, i+open, open); closeAt >= 0 {
			out = append(out, plain.String())
			plain.Reset()
			i = closeAt + open
			continue
		}
		// No matching close: these backticks are ordinary characters.
		plain.WriteString(line[i : i+open])
		i += open
	}
	out = append(out, plain.String())
	return out
}

// backtickRun returns the length of the backtick run starting at i.
func backtickRun(s string, i int) int {
	n := 0
	for i+n < len(s) && s[i+n] == '`' {
		n++
	}
	return n
}

// findRun returns the index of the next backtick run of exactly length n at or
// after from, or -1.
func findRun(s string, from, n int) int {
	for i := from; i < len(s); {
		if s[i] != '`' {
			i++
			continue
		}
		run := backtickRun(s, i)
		if run == n {
			return i
		}
		i += run
	}
	return -1
}

// mentionsIn extracts every `@role` from one routable run of text.
//
// The `@` must not follow an identifier character, so an email address does not
// mention its domain. The name that follows must satisfy the role grammar
// exactly (model.ParseName); anything else is prose that happens to contain an
// at-sign, and inventing a role from it would create work for a binding nobody
// named.
func mentionsIn(text string) []model.Name {
	var out []model.Name
	for i := 0; i < len(text); i++ {
		if text[i] != '@' {
			continue
		}
		if i > 0 && isNameByte(text[i-1]) {
			continue // part of an address or a longer token
		}
		j := i + 1
		for j < len(text) && isNameByte(text[j]) {
			j++
		}
		// Trailing separators are punctuation, not part of the name: a mention
		// at the end of a sentence is still a mention. The set trimmed here is
		// exactly the set isNameByte admits beyond the role grammar, so a
		// mention cannot be lost to the very characters that are only in
		// isNameByte to keep a token together.
		//
		// Trimming does not resurrect an address: "@example.com" trims nothing,
		// keeps its interior dot, and fails the role grammar.
		candidate := strings.TrimRight(text[i+1:j], "-._")
		if candidate == "" {
			continue
		}
		if name, err := model.ParseName("mention", candidate); err == nil {
			out = append(out, name)
		}
		i = j - 1
	}
	return out
}

// isNameByte reports whether b may appear inside a role name or an identifier
// that must not be split.
//
// It is deliberately wider than the role grammar: uppercase letters, dots, and
// underscores cannot appear in a role, but a token containing them is one token,
// and treating `user@Example.com` as a mention of `example` would be worse than
// missing a mention.
func isNameByte(b byte) bool {
	switch {
	case b >= 'a' && b <= 'z', b >= 'A' && b <= 'Z', b >= '0' && b <= '9':
		return true
	case b == '-', b == '_', b == '.':
		return true
	}
	return false
}

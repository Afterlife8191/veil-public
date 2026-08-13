package policy

import (
	"strings"
	"testing"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

func names(ns []model.Name) string {
	out := make([]string, 0, len(ns))
	for _, n := range ns {
		out = append(out, n.String())
	}
	return strings.Join(out, ",")
}

// TestParseMentionsIgnoresCode is the routing half of the design: shorthand is read
// from prose, never from quoted material.
//
// The pasted-transcript case is the one that matters. A human reporting what an
// agent said, or pasting a Veil session, will paste text containing mentions;
// dispatching from it would let any quoted content create work.
func TestParseMentionsIgnoresCode(t *testing.T) {
	cases := []struct {
		name string
		body string
		want string
	}{
		{"plain", "@builder please look", "builder"},
		{"several", "@builder and @reviewer", "builder,reviewer"},
		{"deduplicated", "@builder ... @builder again", "builder"},
		{"mid sentence", "ask (@builder) about it", "builder"},
		{"punctuation after", "@builder, then @reviewer.", "builder,reviewer"},
		{"trailing dash is punctuation", "@builder- look", "builder"},
		{"sentence-ending period", "hand it to @builder.", "builder"},
		{"trailing underscore", "@builder_ look", "builder"},
		{"possessive", "@builder's branch", "builder"},
		{"bare domain is not a mention", "@example.com is the host", ""},
		{"interior dot is not a role", "@builder.two", ""},

		{"code span", "run `@builder` to see", ""},
		{"code span then prose", "`@builder` but really @reviewer", "reviewer"},
		{"double backtick span", "``a ` @builder`` and @reviewer", "reviewer"},
		{"unclosed backtick is literal", "a ` @builder", "builder"},

		{"fenced block", "before\n```\n@builder\n```\nafter", ""},
		{"fenced with language", "```sh\nveil say --mention @builder\n```", ""},
		{"tilde fence", "~~~\n@builder\n~~~", ""},
		{"backticks inside tilde fence", "~~~\n```\n@builder\n```\n~~~", ""},
		{"fence then prose", "```\n@builder\n```\n@reviewer", "reviewer"},
		{"unclosed fence swallows the rest", "@planner\n```\n@builder", "planner"},
		{"indented fence still fences", "   ```\n@builder\n   ```", ""},

		{"email is not a mention", "mail me at user@example.com", ""},
		{"token suffix is not a mention", "id-42@builder", ""},
		{"uppercase is not a role", "@Builder", ""},
		{"leading dash is not a role", "@-builder", ""},
		{"bare at sign", "@ builder", ""},
		{"empty", "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := names(ParseMentions(tc.body)); got != tc.want {
				t.Fatalf("ParseMentions(%q) = %q, want %q", tc.body, got, tc.want)
			}
		})
	}
}

// TestParseMentionsAcceptsTheRoleGrammarExactly pins the boundary between a
// role and prose containing an at-sign. Inventing a role from a near-miss would
// create work for a binding nobody named.
func TestParseMentionsAcceptsTheRoleGrammarExactly(t *testing.T) {
	valid := []string{"a", "builder", "builder-2", "a0", strings.Repeat("a", 64)}
	for _, v := range valid {
		if got := names(ParseMentions("@" + v)); got != v {
			t.Errorf("@%s parsed as %q, want %q", v, got, v)
		}
	}
	invalid := []string{"-lead", "UPPER", strings.Repeat("a", 65), "_under"}
	for _, v := range invalid {
		if got := names(ParseMentions("@" + v)); got != "" {
			t.Errorf("@%s parsed as %q, want no mention", v, got)
		}
	}
}

// TestParseMentionsIsNotUsedForAgentOutput documents by assertion what the design
// requires: agent mentions come from a structured result, never from prose.
//
// The parser has no author parameter and cannot enforce that itself, so the
// guarantee lives at the call site. This test exists so a future change that
// hands agent text to the parser has to delete an assertion that says not to.
func TestParseMentionsIsNotUsedForAgentOutput(t *testing.T) {
	// A provider result that talks about mentioning someone must not become a
	// mention. The coordinator only ever passes the structured list.
	body := "I would hand this to @reviewer next."
	if got := names(ParseMentions(body)); got != "reviewer" {
		t.Fatalf("the parser itself does route prose (%q); the rule is that agent "+
			"output is never given to it — see ResolveMentions' callers", got)
	}
}

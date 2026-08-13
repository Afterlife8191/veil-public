package main

import (
	"flag"
	"io"
	"slices"
	"testing"

	"github.com/Afterlife8191/veil-public/veil"
)

// TestParseArgs covers flag/positional interleaving.
//
// The parser exists because stdlib flag stops at the first non-flag argument,
// and the design puts the positional first on nearly every command. The cases below are
// the ones that decide whether a flag is honoured or silently defaulted — the
// shape of the `--peek` defect this parser was written to fix.
// TestParseArgsOnV1Flags covers the same parser against
// the shared identity flags.
func TestParseArgs(t *testing.T) {
	cases := []struct {
		name string
		args []string
		// want is the positional list the command receives.
		want []string
		// root is the value --root took; "" means it kept its default.
		root    string
		verbose bool
		wantErr bool
	}{
		{
			name: "a flag after the positional is parsed, not swallowed",
			args: []string{"project-a", "--root", "/p"},
			want: []string{"project-a"}, root: "/p",
		},
		{
			name: "a flag before the positional is parsed",
			args: []string{"--root", "/p", "project-a"},
			want: []string{"project-a"}, root: "/p",
		},
		{
			name: "flags on both sides",
			args: []string{"--verbose", "project-a", "--root", "/p"},
			want: []string{"project-a"}, root: "/p", verbose: true,
		},
		{
			// The scan for positionals stops at the first "-", so a value that
			// happens to look like a name is never taken as one.
			name: "a flag's value is not mistaken for a positional",
			args: []string{"--root", "project-a"},
			want: []string{}, root: "project-a",
		},
		{
			name: "no arguments at all",
			args: nil,
			want: []string{},
		},
		{
			// Surfaced, not dropped: the arity check belongs to the command,
			// which knows how many names it accepts.
			name: "extra positionals reach the caller",
			args: []string{"one", "two", "--root", "/p"},
			want: []string{"one", "two"}, root: "/p",
		},
		{
			name: "extra positionals after a flag reach the caller too",
			args: []string{"one", "--root", "/p", "two"},
			want: []string{"one", "two"}, root: "/p",
		},
		{
			// "--" ends flag parsing, so an argument that starts with a dash can
			// still be passed as a positional.
			name: "a terminator lets a dashed positional through",
			args: []string{"--root", "/p", "--", "-weird"},
			want: []string{"-weird"}, root: "/p",
		},
		{
			// The one argument flag will neither consume nor reject. It has to
			// become a positional, or the parse loop never terminates.
			name: "a bare dash is a positional",
			args: []string{"-", "--root", "/p"},
			want: []string{"-"}, root: "/p",
		},
		{
			name:    "an unknown flag is an error, never a positional",
			args:    []string{"project-a", "--nope"},
			wantErr: true,
		},
		{
			name:    "a flag missing its value is an error",
			args:    []string{"project-a", "--root"},
			wantErr: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fs := newFlagSet("test")
			fs.SetOutput(io.Discard)
			root := fs.String("root", "", "project root")
			verbose := fs.Bool("verbose", false, "verbose")

			got, err := parseArgs(fs, tc.args)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("parseArgs(%q) = %q, want an error", tc.args, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseArgs(%q): %v", tc.args, err)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("positionals = %q, want %q", got, tc.want)
			}
			if *root != tc.root {
				t.Errorf("--root = %q, want %q", *root, tc.root)
			}
			if *verbose != tc.verbose {
				t.Errorf("--verbose = %v, want %v", *verbose, tc.verbose)
			}
		})
	}
}

// TestParseArgsLeavesTheFlagSetUsable guards a property the commands rely on:
// every registered flag holds either its parsed value or its default once
// parseArgs returns, so a command may read them without checking fs.Parsed().
func TestParseArgsLeavesTheFlagSetUsable(t *testing.T) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	mode := fs.String("mode", "manual", "dispatch mode")

	if _, err := parseArgs(fs, []string{"project-a"}); err != nil {
		t.Fatal(err)
	}
	if *mode != "manual" {
		t.Errorf("mode = %q, want the default when the flag is absent", *mode)
	}
	if !fs.Parsed() {
		t.Error("the flag set was not parsed")
	}
}

// newV1TestFlags builds a flag set shaped like a real subcommand: the shared
// identity flags (which take values) plus one bool flag (which does not).
func newV1TestFlags() (*flag.FlagSet, *string, *bool) {
	fs := newFlagSet("test")
	fs.SetOutput(io.Discard)
	home, _, _ := idFlags(fs)
	peek := fs.Bool("peek", false, "print without marking read")
	return fs, home, peek
}

// TestParseArgsOnV1Flags is the other half of the same contract: the `--peek`
// defect recorded against the CLI, plus the bool-versus-valued distinction the
// identity flags make load-bearing.
func TestParseArgsOnV1Flags(t *testing.T) {
	tests := []struct {
		name     string
		args     []string
		wantHome string
		wantPeek bool
		wantArgs []string
	}{
		{"flags first", []string{"--peek", "abc"}, "", true, []string{"abc"}},
		{"flags last", []string{"abc", "--peek"}, "", true, []string{"abc"}},
		{"single dash form", []string{"abc", "-peek"}, "", true, []string{"abc"}},
		{"valued flag after id", []string{"abc", "--home", "/tmp/x"}, "/tmp/x", false, []string{"abc"}},
		{"attached value after id", []string{"abc", "--home=/tmp/x"}, "/tmp/x", false, []string{"abc"}},
		{"flags on both sides", []string{"--home", "/tmp/x", "abc", "--peek"}, "/tmp/x", true, []string{"abc"}},
		{"explicit bool value", []string{"abc", "--peek=false"}, "", false, []string{"abc"}},
		{"no positional", []string{"--peek"}, "", true, nil},
		{"only positional", []string{"abc"}, "", false, []string{"abc"}},
		{"two positionals", []string{"abc", "--peek", "def"}, "", true, []string{"abc", "def"}},
		// A bool flag must not swallow the argument after it, or the id would
		// disappear into --peek's value and the command would report no id.
		{"bool does not eat the next word", []string{"--peek", "abc", "--home", "/tmp/x"}, "/tmp/x", true, []string{"abc"}},
		// After "--" everything is positional, including a dash-led word.
		{"terminator protects positionals", []string{"--peek", "--", "-not-a-flag"}, "", true, []string{"-not-a-flag"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fs, home, peek := newV1TestFlags()
			got, err := parseArgs(fs, tt.args)
			if err != nil {
				t.Fatalf("parseArgs(%q): %v", tt.args, err)
			}
			if *home != tt.wantHome {
				t.Errorf("--home = %q, want %q", *home, tt.wantHome)
			}
			if *peek != tt.wantPeek {
				t.Errorf("--peek = %v, want %v", *peek, tt.wantPeek)
			}
			if !slices.Equal(got, tt.wantArgs) {
				t.Errorf("positional args = %q, want %q", got, tt.wantArgs)
			}
		})
	}
}

func TestParseArgsStillRejectsUnknownFlags(t *testing.T) {
	// An unknown flag must reach fs.Parse untouched so it is reported;
	// permuting must not turn a typo into a silently ignored argument.
	for _, args := range [][]string{{"--nope"}, {"abc", "--nope"}, {"abc", "--nope", "value"}} {
		fs, _, _ := newV1TestFlags()
		if _, err := parseArgs(fs, args); err == nil {
			t.Errorf("parseArgs(%q) = nil, want an unknown-flag error", args)
		}
	}
}

// TestParseArgsRejectsAValuelessTrailingFlag pins the behaviour that decided
// which of the two permuters survived unification. The one that reordered the
// arguments itself separated flags from positionals with an explicit "--", so
// a valued flag in last position took the terminator as its value: `veil read
// <id> --home` silently ran against a directory named "--" instead of
// reporting the missing argument.
func TestParseArgsRejectsAValuelessTrailingFlag(t *testing.T) {
	fs, home, _ := newV1TestFlags()
	got, err := parseArgs(fs, []string{"abc", "--home"})
	if err == nil {
		t.Fatalf("parseArgs = %q, --home = %q; want a missing-argument error", got, *home)
	}
}

// TestCmdReadPeekAfterIDDoesNotMarkRead is the regression this change exists
// for. usage() documents `read <id> [--peek]`; before the fix that order
// discarded --peek and renamed the message new -> cur, consuming the unread
// state the reader was trying to preserve.
func TestCmdReadPeekAfterIDDoesNotMarkRead(t *testing.T) {
	root, err := veil.Init(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	id, err := veil.Send(root, veil.Meta{
		From: "archivist", To: "builder", Type: "fyi", Priority: "normal",
	}, "body\n")
	if err != nil {
		t.Fatal(err)
	}

	if err := cmdRead([]string{"--home", root, "--role", "builder", id, "--peek"}); err != nil {
		t.Fatal(err)
	}

	it, err := veil.Find(root, []string{"builder"}, id)
	if err != nil {
		t.Fatal(err)
	}
	if it.State != veil.StateNew {
		t.Fatalf("message state after --peek = %q, want %q", it.State, veil.StateNew)
	}
}

// The un-peeked read must still mark the message read, so the fix cannot be
// "ignore --peek's absence" in disguise.
func TestCmdReadWithoutPeekMarksRead(t *testing.T) {
	root, err := veil.Init(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	id, err := veil.Send(root, veil.Meta{
		From: "archivist", To: "builder", Type: "fyi", Priority: "normal",
	}, "body\n")
	if err != nil {
		t.Fatal(err)
	}

	if err := cmdRead([]string{"--home", root, "--role", "builder", id}); err != nil {
		t.Fatal(err)
	}

	it, err := veil.Find(root, []string{"builder"}, id)
	if err != nil {
		t.Fatal(err)
	}
	if it.State != veil.StateCur {
		t.Fatalf("message state after read = %q, want %q", it.State, veil.StateCur)
	}
}

// Every subcommand that takes a positional must parse through parseArgs.
//
// `veil job override <id> --reason "..."` did not, and a live smoke test caught
// it reporting "exactly one job id is required" for a correctly formed command:
// stdlib flag stopped at the positional, so --reason and its value arrived as
// two more positionals. That is the same defect recorded against
// `veil read <id> --peek`, reappearing in a new command because the fix lives
// in a helper a new command can simply not call.
//
// The regression net is this shape rather than a per-command test: it pins the
// argument layout the command surface documents, which is the
// layout an operator will type.
func TestParseArgsOnJobOverrideShape(t *testing.T) {
	fs := flag.NewFlagSet("job override", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	reason := fs.String("reason", "", "audited justification")

	positional, err := parseArgs(fs, []string{
		"019fdbca-10aa-7003-9a60-0f5b172085f5", "--reason", "checked by hand",
	})
	if err != nil {
		t.Fatalf("parseArgs: %v", err)
	}
	if len(positional) != 1 || positional[0] != "019fdbca-10aa-7003-9a60-0f5b172085f5" {
		t.Fatalf("positional = %v, want the job id alone", positional)
	}
	if *reason != "checked by hand" {
		t.Fatalf("--reason = %q; a discarded reason would fail the audit rule silently", *reason)
	}
}

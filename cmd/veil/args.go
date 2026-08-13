package main

import (
	"flag"
	"slices"
	"strings"
)

// parseArgs parses flags that may appear before *or* after the positional
// arguments, and returns the positionals.
//
// stdlib flag stops parsing at the first non-flag argument, so
// `veil read <id> --peek` would leave --peek unparsed and silently take the
// default — which meant a message was marked read when the operator asked for
// a peek. That is not hypothetical; it is the defect this parser exists to
// fix. The documented command surface puts the positional first, so the parser
// has to accept flags there.
//
// Every subcommand in this binary parses through here. A second permuter would
// be a second set of edge cases to keep in agreement, and the two that briefly
// coexisted did not agree: the other one reordered the arguments itself and
// had to reimplement flag's value-consumption rules, which silently handed
// `veil read <id> --home` the terminator as --home's value instead of
// reporting the missing argument.
//
// Each round takes the leading run of non-flag arguments as positional and
// hands the rest to flag, which stops again at the next positional; the loop
// then repeats on what is left. A single round would only fix the first
// crossing, so `veil send --type fyi <positional> --to reviewer` would still
// drop --to — the same silent default the parser exists to prevent. A flag's
// value is never taken as a positional, because the scan stops
// at the first argument beginning with "-", and flag itself decides what a flag
// consumes.
func parseArgs(fs *flag.FlagSet, args []string) ([]string, error) {
	// Everything after a "--" terminator is positional by definition and is set
	// aside before the scan, so a dashed value there is never read as a flag.
	var tail []string
	if i := slices.Index(args, "--"); i >= 0 {
		tail, args = args[i+1:], args[:i]
	}

	var positional []string
	for len(args) > 0 {
		split := 0
		for split < len(args) && !strings.HasPrefix(args[split], "-") {
			split++
		}
		positional = append(positional, args[:split]...)

		remaining := args[split:]
		if err := fs.Parse(remaining); err != nil {
			return nil, err
		}
		next := fs.Args()
		if len(remaining) > 0 && len(next) == len(remaining) {
			// flag neither consumed nor rejected the head, which only a bare
			// "-" does. Taking it as a positional is what makes the loop
			// terminate; without it this spins forever on one argument.
			positional = append(positional, next[0])
			next = next[1:]
		}
		args = next
	}
	if !fs.Parsed() {
		// No argument reached flag, so nothing set the defaults. A command reads
		// its flags unconditionally and must not see an unparsed set.
		if err := fs.Parse(nil); err != nil {
			return nil, err
		}
	}
	return append(positional, tail...), nil
}

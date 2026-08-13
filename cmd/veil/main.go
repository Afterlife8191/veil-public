// Command veil is a file-based inter-agent communication tool.
// See README.md for how agents use it.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/Afterlife8191/veil-public/veil"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd, args := os.Args[1], os.Args[2:]
	handlers := map[string]func([]string) error{
		"init":   cmdInit,
		"whoami": cmdWhoami,
		"send":   cmdSend,
		"unread": cmdUnread,
		"inbox":  cmdInbox,
		"read":   cmdRead,
		"done":   cmdDone,
		"board":  cmdBoard,
		"claim":  cmdClaim,
		"leave":  cmdLeave,
		"export": cmdExport,
		"scan":   cmdScan,

		// v2 coordinator surface. It shares this binary with the v1 commands
		// above but none of their storage: see the package comments under
		// internal/coordinator.
		"daemon":  cmdDaemon,
		"channel": cmdChannel,
		"agent":   cmdAgent,
		"handoff": cmdHandoff,
		"say":     cmdSay,
		"history": cmdHistory,
		"job":     cmdJob,
		"auto":    cmdAuto,
	}
	h, ok := handlers[cmd]
	if !ok {
		fmt.Fprintf(os.Stderr, "veil: unknown command %q\n\n", cmd)
		usage()
		os.Exit(2)
	}
	if err := h(args); err != nil {
		fmt.Fprintln(os.Stderr, "veil:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprint(os.Stderr, `veil - inter-agent communication

usage: veil <command> [flags]

v1 file store — messages are files under .veil/, no daemon:

  init [dir]                 create .veil/ (default: CWD)
  whoami                     show resolved identity and root
  send --to <box> ...        send a message
  unread                     list unread messages (fast)
  inbox                      list unread + in-progress
  read <id> [--peek]         print a message, mark it read
  done <id>                  archive a handled message
  board                      show active sessions
  claim ...                  add/update your board row
  leave [--remove]           release your board claim
  export --since <YYYY-MM>   write a committable audit bundle
  scan [flags]               fleet-wide oversight + content scan (read-only)

v2 coordinator — channels and jobs in SQLite, served by a local daemon:

  daemon <subcommand>        start/serve/stop/status/logs/rotate-token
  channel <subcommand>       create/list/show/use/pause/resume
  agent <subcommand>         add/list/status/set/set-instructions/enable/disable
  handoff <subcommand>       allow/deny/list agent-to-agent edges
  say [--mention <role>]     post a message and route its mentions
  history [--limit N]        print a channel's messages
  auto on|off                allow or gate automatic agent dispatch
  job <subcommand>           list/show/approve/reject/retry/cancel/override

Channel selection: --channel, else the channel registered for the current
project root, else the default set by "veil channel use".

Identity resolves from --role/--agent, else $VEIL_ROLE/$VEIL_AGENT.
Data dir resolves from --home, else $VEIL_HOME, else nearest .veil/.
`)
}

// idFlags registers the shared identity/home flags on a flag set.
func idFlags(fs *flag.FlagSet) (home, role, agent *string) {
	home = fs.String("home", "", "path to .veil/ (default: search up from CWD)")
	role = fs.String("role", "", "acting role (default $VEIL_ROLE)")
	agent = fs.String("agent", "", "agent id (default $VEIL_AGENT, else role)")
	return
}

func newFlagSet(name string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	return fs
}

func requireBoxes(id veil.Identity) ([]string, error) {
	boxes := id.Boxes()
	if len(boxes) == 0 {
		return nil, fmt.Errorf("no identity: pass --role/--agent or set $VEIL_ROLE")
	}
	return boxes, nil
}

// ---- commands ----

func cmdInit(args []string) error {
	fs := newFlagSet("init")
	rest, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	dir := "."
	if len(rest) > 0 {
		dir = rest[0]
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	root, err := veil.Init(abs)
	if err != nil {
		return err
	}
	fmt.Printf("initialised %s\n", root)
	return nil
}

func cmdWhoami(args []string) error {
	fs := newFlagSet("whoami")
	home, role, agent := idFlags(fs)
	if _, err := parseArgs(fs, args); err != nil {
		return err
	}
	id := veil.ResolveIdentity(*role, *agent)
	fmt.Printf("role:  %s\n", orNone(id.Role))
	fmt.Printf("agent: %s\n", orNone(id.Agent))
	fmt.Printf("boxes: %s\n", orNone(strings.Join(id.Boxes(), ", ")))
	root, err := veil.FindRoot(*home)
	if err != nil {
		fmt.Printf("root:  (none found)\n")
	} else {
		fmt.Printf("root:  %s\n", root)
	}
	return nil
}

func cmdSend(args []string) error {
	fs := newFlagSet("send")
	home, role, agent := idFlags(fs)
	to := fs.String("to", "", "recipient box (role or agent id)")
	typ := fs.String("type", "fyi", "message type")
	re := fs.String("re", "", "artifact this concerns (branch/file/doc)")
	priority := fs.String("priority", "normal", "urgent|normal")
	thread := fs.String("thread", "", "conversation id")
	msg := fs.String("msg", "", "message body (else read stdin)")
	if _, err := parseArgs(fs, args); err != nil {
		return err
	}
	if *to == "" {
		return fmt.Errorf("send: --to is required")
	}
	if !valid(veil.Types, *typ) {
		return fmt.Errorf("send: invalid --type %q (want %s)", *typ, strings.Join(veil.Types, "|"))
	}
	if !valid(veil.Priorities, *priority) {
		return fmt.Errorf("send: invalid --priority %q", *priority)
	}
	root, err := veil.FindRoot(*home)
	if err != nil {
		return err
	}
	id := veil.ResolveIdentity(*role, *agent)
	sender := id.Sender()
	if sender == "" {
		sender = "unknown"
	}
	body := *msg
	if body == "" {
		b, err := io.ReadAll(os.Stdin)
		if err != nil {
			return err
		}
		body = string(b)
	}
	m := veil.Meta{
		From: sender, To: strings.ToLower(*to), Type: *typ,
		Re: *re, Priority: *priority, Thread: *thread,
	}
	msgID, err := veil.Send(root, m, body)
	if err != nil {
		return err
	}
	fmt.Printf("sent -> %s  [%s/%s]  id=%s\n", m.To, *priority, *typ, msgID)
	return nil
}

func cmdUnread(args []string) error {
	fs := newFlagSet("unread")
	home, role, agent := idFlags(fs)
	asJSON := fs.Bool("json", false, "JSON output")
	if _, err := parseArgs(fs, args); err != nil {
		return err
	}
	root, err := veil.FindRoot(*home)
	if err != nil {
		return err
	}
	boxes, err := requireBoxes(veil.ResolveIdentity(*role, *agent))
	if err != nil {
		return err
	}
	items, err := veil.List(root, boxes, []string{veil.StateNew})
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(items)
	}
	if len(items) == 0 {
		fmt.Printf("inbox zero for %s (no unread)\n", strings.Join(boxes, ", "))
		return nil
	}
	fmt.Printf("%d unread for %s:\n", len(items), strings.Join(boxes, ", "))
	for _, it := range items {
		printSummary(it)
	}
	return nil
}

func cmdInbox(args []string) error {
	fs := newFlagSet("inbox")
	home, role, agent := idFlags(fs)
	if _, err := parseArgs(fs, args); err != nil {
		return err
	}
	root, err := veil.FindRoot(*home)
	if err != nil {
		return err
	}
	boxes, err := requireBoxes(veil.ResolveIdentity(*role, *agent))
	if err != nil {
		return err
	}
	items, err := veil.List(root, boxes, []string{veil.StateNew, veil.StateCur})
	if err != nil {
		return err
	}
	if len(items) == 0 {
		fmt.Printf("nothing pending for %s\n", strings.Join(boxes, ", "))
		return nil
	}
	for _, it := range items {
		printSummary(it)
	}
	return nil
}

func cmdRead(args []string) error {
	fs := newFlagSet("read")
	home, role, agent := idFlags(fs)
	peek := fs.Bool("peek", false, "print without marking read")
	rest, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(rest) < 1 {
		return fmt.Errorf("read: message id required")
	}
	root, err := veil.FindRoot(*home)
	if err != nil {
		return err
	}
	boxes, err := requireBoxes(veil.ResolveIdentity(*role, *agent))
	if err != nil {
		return err
	}
	it, err := veil.Find(root, boxes, rest[0])
	if err != nil {
		return err
	}
	meta, body, err := veil.Read(root, it, *peek)
	if err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("message already handled by another agent")
		}
		return err
	}
	fmt.Printf("--- %s ---\n", it.ID)
	printMeta(meta)
	fmt.Printf("\n%s\n", strings.TrimRight(body, "\n"))
	if !*peek && it.State == veil.StateNew {
		fmt.Printf("\n[marked read -> %s/cur]\n", it.Box)
	}
	return nil
}

func cmdDone(args []string) error {
	fs := newFlagSet("done")
	home, role, agent := idFlags(fs)
	rest, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(rest) < 1 {
		return fmt.Errorf("done: message id required")
	}
	root, err := veil.FindRoot(*home)
	if err != nil {
		return err
	}
	boxes, err := requireBoxes(veil.ResolveIdentity(*role, *agent))
	if err != nil {
		return err
	}
	it, err := veil.Find(root, boxes, rest[0])
	if err != nil {
		return err
	}
	if err := veil.Done(root, it); err != nil {
		return err
	}
	fmt.Printf("archived %s\n", it.ID)
	return nil
}

func cmdBoard(args []string) error {
	fs := newFlagSet("board")
	home, _, _ := idFlags(fs)
	asJSON := fs.Bool("json", false, "JSON output")
	render := fs.Bool("render", false, "(re)write BOARD.md")
	if _, err := parseArgs(fs, args); err != nil {
		return err
	}
	root, err := veil.FindRoot(*home)
	if err != nil {
		return err
	}
	if *render {
		if err := veil.RenderBoard(root); err != nil {
			return err
		}
		fmt.Printf("wrote %s\n", filepath.Join(root, "BOARD.md"))
		return nil
	}
	rows, err := veil.LoadRows(root)
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(rows)
	}
	if len(rows) == 0 {
		fmt.Println("board: no active sessions")
		return nil
	}
	for _, r := range rows {
		fmt.Printf("%-14s %-11s %-8s %s\n", r.Agent, r.Role, r.Status, r.Task)
		if r.Touching != "" {
			fmt.Printf("%-14s touching: %s\n", "", r.Touching)
		}
	}
	return nil
}

func cmdClaim(args []string) error {
	fs := newFlagSet("claim")
	home, role, agent := idFlags(fs)
	task := fs.String("task", "", "what you are doing")
	touching := fs.String("touching", "", "files/branch you will modify")
	status := fs.String("status", "", "active|blocked|done (default active)")
	if _, err := parseArgs(fs, args); err != nil {
		return err
	}
	root, err := veil.FindRoot(*home)
	if err != nil {
		return err
	}
	id := veil.ResolveIdentity(*role, *agent)
	if id.Agent == "" {
		return fmt.Errorf("no identity: pass --agent/--role or set $VEIL_AGENT")
	}
	row, _, err := veil.LoadRow(root, id.Agent)
	if err != nil {
		return err
	}
	row.Agent = id.Agent
	if id.Role != "" {
		row.Role = id.Role
	}
	if isSet(fs, "task") {
		row.Task = *task
	}
	if isSet(fs, "touching") {
		row.Touching = *touching
	}
	if *status != "" {
		row.Status = *status
	}
	if row.Status == "" {
		row.Status = "active"
	}
	if err := veil.SaveRow(root, row); err != nil {
		return err
	}
	fmt.Printf("board: %s [%s] %s\n", row.Agent, row.Status, row.Task)
	return nil
}

func cmdLeave(args []string) error {
	fs := newFlagSet("leave")
	home, role, agent := idFlags(fs)
	remove := fs.Bool("remove", false, "delete the row instead of marking done")
	if _, err := parseArgs(fs, args); err != nil {
		return err
	}
	root, err := veil.FindRoot(*home)
	if err != nil {
		return err
	}
	id := veil.ResolveIdentity(*role, *agent)
	if id.Agent == "" {
		return fmt.Errorf("no identity: pass --agent/--role or set $VEIL_AGENT")
	}
	if *remove {
		if err := veil.RemoveRow(root, id.Agent); err != nil {
			return err
		}
		fmt.Printf("board: removed %s\n", id.Agent)
		return nil
	}
	row, ok, err := veil.LoadRow(root, id.Agent)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("no board row for %s", id.Agent)
	}
	row.Status = "done"
	if err := veil.SaveRow(root, row); err != nil {
		return err
	}
	fmt.Printf("board: %s -> done\n", id.Agent)
	return nil
}

func cmdExport(args []string) error {
	fs := newFlagSet("export")
	home, _, _ := idFlags(fs)
	out := fs.String("out", "veil-audit", "output directory")
	since := fs.String("since", "", "only months >= YYYY-MM")
	if _, err := parseArgs(fs, args); err != nil {
		return err
	}
	root, err := veil.FindRoot(*home)
	if err != nil {
		return err
	}
	outAbs, err := filepath.Abs(*out)
	if err != nil {
		return err
	}
	n, err := veil.Export(root, outAbs, *since)
	if err != nil {
		return err
	}
	fmt.Printf("exported %d message(s) -> %s\n", n, *out)
	return nil
}

func cmdScan(args []string) error {
	fs := newFlagSet("scan")
	home := fs.String("home", "", "path to .veil/ (default: search up from CWD)")
	asJSON := fs.Bool("json", false, "machine output (findings still redacted)")
	urgentOnly := fs.Bool("urgent-only", false, "show only urgent items; suppress BY BOX")
	noContent := fs.Bool("no-content", false, "skip content scan (oversight only)")
	includeArchive := fs.Bool("include-archive", false, "also scan archive/** for findings")
	since := fs.String("since", "", "with --include-archive, only months >= YYYY-MM")
	rulesFile := fs.String("rules", "", "load extra detector rules from FILE")
	boxGlob := fs.String("box", "", "restrict to boxes matching this glob")
	entropy := fs.Bool("entropy", false, "enable the high-entropy-string heuristic")
	watch := fs.String("watch", "", "re-run every DURATION (e.g. 30s, 2m) and print deltas")
	if _, err := parseArgs(fs, args); err != nil {
		return err
	}
	if *watch != "" && *asJSON {
		return fmt.Errorf("scan: --watch does not support --json yet")
	}
	var watchEvery time.Duration
	if *watch != "" {
		d, err := time.ParseDuration(*watch)
		if err != nil {
			return fmt.Errorf("scan: invalid --watch duration: %w", err)
		}
		if d <= 0 {
			return fmt.Errorf("scan: --watch duration must be positive, got %s", *watch)
		}
		watchEvery = d
	}

	root, err := veil.FindRoot(*home)
	if err != nil {
		return err
	}
	allBoxes, err := veil.ListBoxes(root)
	if err != nil {
		return err
	}
	boxes := allBoxes
	if *boxGlob != "" {
		boxes = nil
		for _, b := range allBoxes {
			matched, err := path.Match(*boxGlob, b)
			if err != nil {
				return fmt.Errorf("scan: invalid --box glob: %w", err)
			}
			if matched {
				boxes = append(boxes, b)
			}
		}
	}

	rules := veil.BuiltinRules()
	if *rulesFile != "" {
		rules, err = veil.LoadRules(*rulesFile, rules)
		if err != nil {
			return err
		}
	}
	content := !*noContent

	snap, err := veil.Scan(root, boxes, *includeArchive, *since, content, rules, *entropy)
	if err != nil {
		return err
	}

	if *asJSON {
		return printJSON(snap)
	}
	veil.RenderOversight(os.Stdout, snap, *urgentOnly)
	if content {
		veil.RenderFindings(os.Stdout, snap.Findings)
	}

	if *watch == "" {
		return nil
	}
	prev := snap
	for {
		time.Sleep(watchEvery)
		curr, err := veil.Scan(root, boxes, *includeArchive, *since, content, rules, *entropy)
		if err != nil {
			return err
		}
		delta := veil.Diff(prev, curr)
		veil.RenderDelta(os.Stdout, time.Now(), delta)
		prev = curr
	}
}

// ---- output helpers ----

func printSummary(it veil.Item) {
	tag := " "
	if it.Meta.Priority == "urgent" {
		tag = "!"
	}
	state := ""
	if it.State != veil.StateNew {
		state = "  (" + it.State + ")"
	}
	re := it.Meta.Re
	if re == "" {
		re = "-"
	}
	fmt.Printf("%s %s\n    %s -> %s  [%s]  re: %s%s\n",
		tag, it.ID, orQ(it.Meta.From), it.Box, orQ(it.Meta.Type), re, state)
}

func printMeta(m veil.Meta) {
	for _, kv := range [][2]string{
		{"from", m.From}, {"to", m.To}, {"type", m.Type}, {"re", m.Re},
		{"priority", m.Priority}, {"thread", m.Thread}, {"created", m.Created},
	} {
		if kv[1] != "" {
			fmt.Printf("%s: %s\n", kv[0], kv[1])
		}
	}
}

func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func orNone(s string) string {
	if s == "" {
		return "(unset)"
	}
	return s
}

func orQ(s string) string {
	if s == "" {
		return "?"
	}
	return s
}

func valid(set []string, v string) bool {
	for _, s := range set {
		if s == v {
			return true
		}
	}
	return false
}

func isSet(fs *flag.FlagSet, name string) bool {
	found := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == name {
			found = true
		}
	})
	return found
}

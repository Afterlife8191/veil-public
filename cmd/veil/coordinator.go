package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/Afterlife8191/veil-public/internal/coordinator/client"
	"github.com/Afterlife8191/veil-public/internal/coordinator/httpapi"
	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// The v2 coordinator commands. None of them shadows a v1 command name, so
// none of them creates a partial cutover, for the same reason `daemon` does
// not: no command may have a meaning that depends on ambient state, and
// there is no v1 `channel`, `agent`, `handoff`, `say`, `history`, or `auto` to
// be ambiguous with. `scan` and `export` do collide and are therefore left
// alone until the Phase 1 cutover promotes them atomically.

// newKey mints a per-invocation idempotency key.
//
// Every mutating call gets one, so a command interrupted between sending its
// request and reading the response can be re-run without creating the work
// twice. It is minted here rather than by the client because it identifies this
// *invocation*: a retry the user performs by pressing up-arrow is a new
// request, and should be.
func newKey() model.IdempotencyKey { return model.IdempotencyKey(model.NewID().String()) }

func coordinatorClient() (*client.Client, error) { return newDaemonClient() }

// resolvedChannel builds the client and resolves the channel one command acts
// on.
func resolvedChannel(explicit string) (*client.Client, string, error) {
	c, err := coordinatorClient()
	if err != nil {
		return nil, "", err
	}
	ref, err := resolveChannel(context.Background(), c, explicit)
	if err != nil {
		return nil, "", err
	}
	return c, ref, nil
}

// channelFlag registers the --channel selector shared by every channel-scoped
// command.
func channelFlag(fs *flag.FlagSet) *string {
	return fs.String("channel", "", "channel name (default: the current project root, then the recorded default)")
}

// --- veil channel -------------------------------------------------------

func channelUsage() {
	fmt.Fprint(os.Stderr, `veil channel - coordination namespaces

usage: veil channel <subcommand> [flags]

  create <name> --root <dir>   register a channel for one project root
  list                         list registered channels
  show [<name>]                show one channel
  use <name>                   record the default channel for this user
  pause [--channel <name>]     stop new work from starting
  resume [--channel <name>]    allow work to start again
`)
}

func cmdChannel(args []string) error {
	if len(args) == 0 {
		channelUsage()
		return errors.New("channel: subcommand required")
	}
	sub, rest := args[0], args[1:]
	switch sub {
	case "create":
		return cmdChannelCreate(rest)
	case "list":
		return cmdChannelList(rest)
	case "show":
		return cmdChannelShow(rest)
	case "use":
		return cmdChannelUse(rest)
	case "pause":
		return cmdChannelLifecycle(rest, "paused")
	case "resume":
		return cmdChannelLifecycle(rest, "active")
	default:
		channelUsage()
		return fmt.Errorf("channel: unknown subcommand %q", sub)
	}
}

func cmdChannelCreate(args []string) error {
	fs := newFlagSet("channel create")
	root := fs.String("root", "", "project root directory (default: the working directory)")
	mode := fs.String("mode", "manual", "dispatch mode: auto|manual")
	asJSON := fs.Bool("json", false, "JSON output")
	rest, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(rest) != 1 {
		return errors.New("channel create: exactly one channel name is required")
	}
	dir := *root
	if dir == "" {
		cwd, err := os.Getwd()
		if err != nil {
			return err
		}
		dir = cwd
	}
	c, err := coordinatorClient()
	if err != nil {
		return err
	}
	ch, _, err := c.CreateChannel(context.Background(), httpapi.CreateChannelBody{
		Name: rest[0], Root: dir, DispatchMode: *mode,
	}, newKey())
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(ch)
	}
	fmt.Printf("channel %s registered for %s (%s dispatch)\n", ch.Name, ch.Root, ch.DispatchMode)
	return nil
}

func cmdChannelList(args []string) error {
	fs := newFlagSet("channel list")
	asJSON := fs.Bool("json", false, "JSON output")
	if err := fs.Parse(args); err != nil {
		return err
	}
	c, err := coordinatorClient()
	if err != nil {
		return err
	}
	channels, err := c.ListChannels(context.Background())
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(channels)
	}
	if len(channels) == 0 {
		fmt.Println("no channels registered")
		return nil
	}
	for _, ch := range channels {
		fmt.Printf("%-20s %-8s %-8s %s\n", ch.Name, ch.DispatchMode, ch.Lifecycle, ch.Root)
	}
	return nil
}

func cmdChannelShow(args []string) error {
	fs := newFlagSet("channel show")
	channel := channelFlag(fs)
	asJSON := fs.Bool("json", false, "JSON output")
	rest, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	// The name is optional here and required elsewhere, but a second one is a
	// mistake either way: silently ignoring it would show the operator a
	// different channel from the one they last typed.
	if len(rest) > 1 {
		return errors.New("channel show: at most one channel name is accepted")
	}
	explicit := *channel
	if len(rest) == 1 {
		explicit = rest[0]
	}
	c, ref, err := resolvedChannel(explicit)
	if err != nil {
		return err
	}
	ch, err := c.Channel(context.Background(), ref)
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(ch)
	}
	fmt.Printf("channel:  %s\n", ch.Name)
	fmt.Printf("root:     %s\n", ch.Root)
	fmt.Printf("dispatch: %s\n", ch.DispatchMode)
	fmt.Printf("state:    %s\n", ch.Lifecycle)
	fmt.Printf("limits:   depth %d · %d jobs/chain · %d queued/binding · %d KiB/message\n",
		ch.Limits.MaxHandoffDepth, ch.Limits.MaxJobsPerChain,
		ch.Limits.MaxQueuedPerBinding, ch.Limits.MaxMessageBytes/1024)
	return nil
}

func cmdChannelUse(args []string) error {
	fs := newFlagSet("channel use")
	rest, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(rest) != 1 {
		return errors.New("channel use: exactly one channel name is required")
	}
	name := rest[0]
	c, err := coordinatorClient()
	if err != nil {
		return err
	}
	// Verify it exists before recording it. A default pointing at nothing turns
	// every later command into a confusing 404 rather than a clear error here.
	ch, err := c.Channel(context.Background(), name)
	if err != nil {
		return err
	}
	if err := writeDefaultChannel(ch.Name); err != nil {
		return err
	}
	fmt.Printf("default channel set to %s\n", ch.Name)
	return nil
}

func cmdChannelLifecycle(args []string, lifecycle string) error {
	fs := newFlagSet("channel " + lifecycle)
	channel := channelFlag(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	c, ref, err := resolvedChannel(*channel)
	if err != nil {
		return err
	}
	ch, err := c.SetLifecycle(context.Background(), ref, lifecycle, newKey())
	if err != nil {
		return err
	}
	if ch.Lifecycle == "paused" {
		fmt.Printf("%s paused: no new work will start\n", ch.Name)
	} else {
		fmt.Printf("%s resumed\n", ch.Name)
	}
	return nil
}

// --- veil agent ---------------------------------------------------------

func agentUsage() {
	fmt.Fprint(os.Stderr, `veil agent - role bindings

usage: veil agent <subcommand> [flags]

  add --role <r> --provider claude|codex [--instructions-file <f>]
      [--model <m>] [--effort <e>] [--profile observe|workspace|custom]
  list                                    list this channel's bindings
  status <role>                           show one binding and its config
  set <role> [--model <m> | --no-model] [--effort <e> | --no-effort]
  set-instructions <role> --file <f> --reset-session
  enable|disable <role>

Every subcommand accepts --channel <name>.
`)
}

func cmdAgent(args []string) error {
	if len(args) == 0 {
		agentUsage()
		return errors.New("agent: subcommand required")
	}
	sub, rest := args[0], args[1:]
	switch sub {
	case "add":
		return cmdAgentAdd(rest)
	case "list":
		return cmdAgentList(rest)
	case "status":
		return cmdAgentStatus(rest)
	case "set":
		return cmdAgentSet(rest)
	case "set-instructions":
		return cmdAgentSetInstructions(rest)
	case "enable":
		return cmdAgentEnabled(rest, true)
	case "disable":
		return cmdAgentEnabled(rest, false)
	default:
		agentUsage()
		return fmt.Errorf("agent: unknown subcommand %q", sub)
	}
}

func cmdAgentAdd(args []string) error {
	fs := newFlagSet("agent add")
	channel := channelFlag(fs)
	role := fs.String("role", "", "channel-local role name")
	provider := fs.String("provider", "", "claude|codex")
	executable := fs.String("executable", "", "provider CLI path (default: the provider name on PATH)")
	profile := fs.String("profile", "observe", "permission profile: observe|workspace|custom")
	modelValue := fs.String("model", "", "provider model (default: the provider's own)")
	effort := fs.String("effort", "", "provider effort level (default: the provider's own)")
	instructions := fs.String("instructions-file", "", "role instruction file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *role == "" || *provider == "" {
		return errors.New("agent add: --role and --provider are required")
	}
	c, ref, err := resolvedChannel(*channel)
	if err != nil {
		return err
	}
	b, err := c.AddAgent(context.Background(), ref, httpapi.AddAgentBody{
		Role: *role, Provider: *provider, Executable: *executable, Profile: *profile,
		Model: *modelValue, Effort: *effort, InstructionsFile: *instructions,
	}, newKey())
	if err != nil {
		return err
	}
	fmt.Printf("agent %s added (%s, %s transport, %s)\n", b.Role, b.Provider, b.Transport, b.Confinement)
	return nil
}

func cmdAgentList(args []string) error {
	fs := newFlagSet("agent list")
	channel := channelFlag(fs)
	asJSON := fs.Bool("json", false, "JSON output")
	if err := fs.Parse(args); err != nil {
		return err
	}
	c, ref, err := resolvedChannel(*channel)
	if err != nil {
		return err
	}
	agents, err := c.ListAgents(context.Background(), ref)
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(agents)
	}
	if len(agents) == 0 {
		fmt.Println("no agents bound in this channel")
		return nil
	}
	for _, a := range agents {
		state := a.WorkerState
		if !a.Enabled {
			state = "disabled"
		}
		fmt.Printf("%-14s %-8s %-10s %-16s %s\n", a.Role, a.Provider, a.Transport, state, a.Confinement)
	}
	return nil
}

func cmdAgentStatus(args []string) error {
	fs := newFlagSet("agent status")
	channel := channelFlag(fs)
	asJSON := fs.Bool("json", false, "JSON output")
	rest, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(rest) != 1 {
		return errors.New("agent status: exactly one role is required")
	}
	c, ref, err := resolvedChannel(*channel)
	if err != nil {
		return err
	}
	st, err := c.AgentStatus(context.Background(), ref, rest[0])
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(st)
	}
	fmt.Printf("role:       %s\n", st.Binding.Role)
	fmt.Printf("provider:   %s (%s)\n", st.Binding.Provider, st.Binding.Executable)
	fmt.Printf("transport:  %s\n", st.Binding.Transport)
	fmt.Printf("confine:    %s\n", st.Binding.Confinement)
	fmt.Printf("worker:     %s\n", st.Binding.WorkerState)
	fmt.Printf("session:    %s\n", yesNo(st.Binding.HasSession))
	fmt.Printf("enabled:    %s\n", yesNo(st.Binding.Enabled))
	if st.Effective != nil {
		printRevision("effective", *st.Effective)
	}
	if st.Pending != nil {
		printRevision("pending", *st.Pending)
	}
	return nil
}

func printRevision(label string, r httpapi.ConfigRevisionView) {
	fmt.Printf("%s:  revision %d · model %s · effort %s · profile %s\n",
		label, r.Revision, orProviderDefault(r.Model), orProviderDefault(r.Effort), r.Profile)
	if r.InstructionsSource != "" {
		fmt.Printf("            instructions %s (%s…)\n", r.InstructionsSource, r.InstructionsDigest[:12])
	}
}

// orProviderDefault renders an unset model or effort as what it actually means.
// An empty column would read as "none", which is the opposite: no flag is
// passed, so the provider chooses.
func orProviderDefault(s string) string {
	if s == "" {
		return "provider default"
	}
	return s
}

func yesNo(b bool) string {
	if b {
		return "yes"
	}
	return "no"
}

func cmdAgentSet(args []string) error {
	fs := newFlagSet("agent set")
	channel := channelFlag(fs)
	modelValue := fs.String("model", "", "provider model")
	noModel := fs.Bool("no-model", false, "return the model to the provider default")
	effort := fs.String("effort", "", "provider effort level")
	noEffort := fs.Bool("no-effort", false, "return the effort level to the provider default")
	rest, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(rest) != 1 {
		return errors.New("agent set: exactly one role is required")
	}
	body := httpapi.SetAgentConfigBody{NoModel: *noModel, NoEffort: *noEffort}
	// isSet distinguishes an explicitly empty flag from an absent one, which is
	// what makes "leave it alone" and "clear it" different requests.
	if isSet(fs, "model") {
		body.Model = modelValue
	}
	if isSet(fs, "effort") {
		body.Effort = effort
	}

	c, ref, err := resolvedChannel(*channel)
	if err != nil {
		return err
	}
	out, err := c.SetAgentConfig(context.Background(), ref, rest[0], body, newKey())
	if err != nil {
		return err
	}
	printConfigResult(out)
	return nil
}

func cmdAgentSetInstructions(args []string) error {
	fs := newFlagSet("agent set-instructions")
	channel := channelFlag(fs)
	file := fs.String("file", "", "role instruction file")
	reset := fs.Bool("reset-session", false, "confirm that the provider session is discarded")
	rest, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(rest) != 1 {
		return errors.New("agent set-instructions: exactly one role is required")
	}
	if *file == "" {
		return errors.New("agent set-instructions: --file is required")
	}
	c, ref, err := resolvedChannel(*channel)
	if err != nil {
		return err
	}
	out, err := c.SetInstructions(context.Background(), ref, rest[0],
		httpapi.SetInstructionsBody{File: *file, ResetSession: *reset}, newKey())
	if err != nil {
		return err
	}
	printConfigResult(out)
	fmt.Println("the provider session was reset: the next turn starts a new conversation")
	return nil
}

func printConfigResult(out httpapi.ConfigRevisionResultView) {
	if out.Activated {
		fmt.Printf("revision %d active: model %s · effort %s\n",
			out.Revision.Revision, orProviderDefault(out.Revision.Model), orProviderDefault(out.Revision.Effort))
	} else {
		fmt.Printf("revision %d pending: it activates when the running attempt finishes\n",
			out.Revision.Revision)
	}
	if out.SupersededRevision != "" {
		fmt.Println("an earlier pending revision was superseded and will not activate")
	}
	if n := len(out.AffectedJobs); n > 0 {
		fmt.Printf("%d queued %s will start under the new revision\n", n, plural(n, "job", "jobs"))
	}
}

func cmdAgentEnabled(args []string, enabled bool) error {
	verb := "enable"
	if !enabled {
		verb = "disable"
	}
	fs := newFlagSet("agent " + verb)
	channel := channelFlag(fs)
	rest, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(rest) != 1 {
		return fmt.Errorf("agent %s: exactly one role is required", verb)
	}
	c, ref, err := resolvedChannel(*channel)
	if err != nil {
		return err
	}
	b, err := c.SetAgentEnabled(context.Background(), ref, rest[0], enabled, newKey())
	if err != nil {
		return err
	}
	fmt.Printf("agent %s %sd\n", b.Role, verb)
	return nil
}

// --- veil handoff -------------------------------------------------------

func handoffUsage() {
	fmt.Fprint(os.Stderr, `veil handoff - agent-to-agent routing policy

usage: veil handoff <subcommand> [flags]

  allow --from <role> --to <role>   permit one directed edge
  deny  --from <role> --to <role>   withdraw one directed edge
  list                              show the allowed edges

The default is deny: with no rules, no agent may create work for another.
Owner mentions are never restricted by these rules.
`)
}

func cmdHandoff(args []string) error {
	if len(args) == 0 {
		handoffUsage()
		return errors.New("handoff: subcommand required")
	}
	sub, rest := args[0], args[1:]
	switch sub {
	case "allow":
		return cmdHandoffSet(rest, true)
	case "deny":
		return cmdHandoffSet(rest, false)
	case "list":
		return cmdHandoffList(rest)
	default:
		handoffUsage()
		return fmt.Errorf("handoff: unknown subcommand %q", sub)
	}
}

func cmdHandoffSet(args []string, allow bool) error {
	verb := "allow"
	if !allow {
		verb = "deny"
	}
	fs := newFlagSet("handoff " + verb)
	channel := channelFlag(fs)
	from := fs.String("from", "", "source role")
	to := fs.String("to", "", "target role")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *from == "" || *to == "" {
		return fmt.Errorf("handoff %s: --from and --to are required", verb)
	}
	c, ref, err := resolvedChannel(*channel)
	if err != nil {
		return err
	}
	out, err := c.SetHandoff(context.Background(), ref, *from, *to, allow, newKey())
	if err != nil {
		return err
	}
	if !out.Changed {
		fmt.Printf("%s -> %s was already %sed\n", *from, *to, verb)
		return nil
	}
	fmt.Printf("%s -> %s %sed\n", *from, *to, verb)
	return nil
}

func cmdHandoffList(args []string) error {
	fs := newFlagSet("handoff list")
	channel := channelFlag(fs)
	asJSON := fs.Bool("json", false, "JSON output")
	if err := fs.Parse(args); err != nil {
		return err
	}
	c, ref, err := resolvedChannel(*channel)
	if err != nil {
		return err
	}
	rules, err := c.ListHandoffs(context.Background(), ref)
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(rules)
	}
	if len(rules) == 0 {
		fmt.Println("no handoff rules: agent-to-agent dispatch is denied by default")
		return nil
	}
	for _, r := range rules {
		fmt.Printf("%s -> %s\n", r.From, r.To)
	}
	return nil
}

// --- veil say / history / auto ------------------------------------------

func cmdSay(args []string) error {
	fs := newFlagSet("say")
	channel := channelFlag(fs)
	msg := fs.String("msg", "", "message text (default: read stdin)")
	priority := fs.String("priority", "normal", "normal|urgent")
	task := fs.String("task", "", "mention task text (default: the message body)")
	var mentions stringList
	fs.Var(&mentions, "mention", "explicitly mention a role (repeatable)")
	asJSON := fs.Bool("json", false, "JSON output")
	if err := fs.Parse(args); err != nil {
		return err
	}

	body := *msg
	if body == "" {
		read, err := io.ReadAll(bufio.NewReader(os.Stdin))
		if err != nil {
			return err
		}
		body = strings.TrimRight(string(read), "\n")
	}
	if strings.TrimSpace(body) == "" {
		return errors.New("say: a message body is required (--msg or stdin)")
	}

	c, ref, err := resolvedChannel(*channel)
	if err != nil {
		return err
	}
	out, _, err := c.Say(context.Background(), ref, httpapi.SayBody{
		Body: body, Mentions: mentions, Priority: *priority, Task: *task,
	}, newKey())
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(out)
	}
	fmt.Printf("posted #%d\n", out.Message.Seq)
	for _, m := range out.Mentions {
		printMention(m)
	}
	if out.ChainExhausted {
		fmt.Println("note: this chain has reached its limit; further automatic work is quarantined")
	}
	return nil
}

// printMention renders one mention's outcome.
//
// An unresolved mention prints its reason. The whole point of recording a
// resolution is that "nothing happened" and "the coordinator decided nothing
// should happen" are different, and a CLI that printed only the jobs would
// collapse them.
func printMention(m httpapi.MentionView) {
	switch m.Resolution {
	case "resolved":
		fmt.Printf("  -> %s: queued (%s)\n", m.TargetRole, m.EffectivePriority)
	case "quarantined_policy", "quarantined_limit":
		fmt.Printf("  -> %s: quarantined — %s\n", m.TargetRole, m.ResolutionDetail)
	default:
		fmt.Printf("  -> %s: no job — %s\n", m.TargetRole, m.ResolutionDetail)
	}
	if m.Downgraded {
		fmt.Printf("     priority downgraded from %s to %s\n", m.RequestedPriority, m.EffectivePriority)
	}
}

func cmdHistory(args []string) error {
	fs := newFlagSet("history")
	channel := channelFlag(fs)
	limit := fs.Int("limit", 50, "how many messages to show")
	before := fs.Int64("before", 0, "show messages before this channel sequence")
	asJSON := fs.Bool("json", false, "JSON output")
	if err := fs.Parse(args); err != nil {
		return err
	}
	c, ref, err := resolvedChannel(*channel)
	if err != nil {
		return err
	}
	msgs, page, err := c.History(context.Background(), ref, *before, *limit)
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(msgs)
	}
	for _, m := range msgs {
		printHistoryLine(m)
	}
	if page != nil && page.HasMore {
		fmt.Printf("(older messages exist: --before %s)\n", page.NextCursor)
	}
	return nil
}

// printHistoryLine renders one message.
//
// Control characters are escaped with %q rather than printed. the design requires it
// and acceptance scenario 14 tests it: channel content is untrusted, and a
// terminal that obeys an escape sequence in it can be made to show something
// other than what is stored.
func printHistoryLine(m httpapi.MessageView) {
	author := m.AuthorType
	switch m.Kind {
	case "system_event":
		author = "system"
	case "withheld":
		fmt.Printf("#%-4d %-8s [content withheld: see finding %s]\n", m.Seq, author, m.FindingID)
		return
	}
	for i, line := range strings.Split(m.Body, "\n") {
		if i == 0 {
			fmt.Printf("#%-4d %-8s %s\n", m.Seq, author, escapeControl(line))
			continue
		}
		fmt.Printf("%14s%s\n", "", escapeControl(line))
	}
}

// escapeControl renders a line with control characters made visible.
func escapeControl(s string) string {
	if !strings.ContainsFunc(s, func(r rune) bool { return r < 0x20 || r == 0x7f }) {
		return s
	}
	quoted := fmt.Sprintf("%q", s)
	// %q wraps the whole line in quotes; strip them so the rendering stays a
	// line of text rather than a Go literal.
	return strings.TrimSuffix(strings.TrimPrefix(quoted, `"`), `"`)
}

func cmdAuto(args []string) error {
	if len(args) == 0 {
		return errors.New("auto: on|off required")
	}
	var mode string
	switch args[0] {
	case "on":
		mode = "auto"
	case "off":
		mode = "manual"
	default:
		return fmt.Errorf("auto: expected on or off, got %q", args[0])
	}

	fs := newFlagSet("auto")
	channel := channelFlag(fs)
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	c, ref, err := resolvedChannel(*channel)
	if err != nil {
		return err
	}
	out, err := c.SetDispatchMode(context.Background(), ref, mode, newKey())
	if err != nil {
		return err
	}
	fmt.Printf("%s dispatch is %s\n", out.Channel.Name, out.Channel.DispatchMode)
	if n := len(out.HeldJobs); n > 0 {
		fmt.Printf("%d queued agent %s held for approval; release with `veil job approve <id>`\n",
			n, plural(n, "job", "jobs"))
	}
	return nil
}

// stringList collects a repeatable flag.
type stringList []string

func (l *stringList) String() string { return strings.Join(*l, ",") }
func (l *stringList) Set(v string) error {
	*l = append(*l, v)
	return nil
}

func plural(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}

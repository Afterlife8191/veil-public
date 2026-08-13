package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/client"
	"github.com/Afterlife8191/veil-public/internal/coordinator/daemon"
	"github.com/Afterlife8191/veil-public/internal/coordinator/paths"
)

// daemonUsage documents the v2 coordinator subcommands.
func daemonUsage() {
	fmt.Fprint(os.Stderr, `veil daemon - v2 coordinator process

usage: veil daemon <subcommand> [flags]

  start                      launch the coordinator and wait until it is ready
  serve                      run the coordinator in the foreground
  stop                       ask the running coordinator to shut down
  status [--json]            show coordinator status
  logs [--lines N]           print the tail of the coordinator log
  rotate-token               install a new owner token and invalidate the old

State resolves from $XDG_STATE_HOME/veil, $XDG_CONFIG_HOME/veil, and
$XDG_RUNTIME_DIR/veil. Every subcommand except start and serve talks to the
running coordinator over its private Unix socket.
`)
}

// cmdDaemon dispatches the v2 coordinator subcommands.
//
// These are the first v2 commands on the public surface. They do not create a
// *partial cutover*, the failure mode where a command
// name means v1 or v2 depending on ambient state. No v1 command is named
// `daemon`, so there is nothing here to dispatch ambiguously — and a
// coordinator that cannot be started is a coordinator that cannot be reviewed.
// The v1 commands remain the entire storage surface until the Phase 1 gate.
func cmdDaemon(args []string) error {
	if len(args) == 0 {
		daemonUsage()
		return errors.New("daemon: subcommand required")
	}
	sub, rest := args[0], args[1:]
	switch sub {
	case "start":
		return cmdDaemonStart(rest)
	case "serve":
		return cmdDaemonServe(rest)
	case "stop":
		return cmdDaemonStop(rest)
	case "status":
		return cmdDaemonStatus(rest)
	case "logs":
		return cmdDaemonLogs(rest)
	case "rotate-token":
		return cmdDaemonRotateToken(rest)
	default:
		daemonUsage()
		return fmt.Errorf("daemon: unknown subcommand %q", sub)
	}
}

func cmdDaemonStart(args []string) error {
	fs := newFlagSet("daemon start")
	if _, err := parseArgs(fs, args); err != nil {
		return err
	}
	p, err := paths.Resolve()
	if err != nil {
		return err
	}
	if err := daemon.Start("", p); err != nil {
		return err
	}
	fmt.Printf("coordinator ready on %s\n", p.Socket)
	return nil
}

// cmdDaemonServe runs the coordinator in this process.
//
// `daemon start` launches the binary in this mode; it is also the mode to use
// under a process supervisor, or when watching the coordinator's own output
// during development.
func cmdDaemonServe(args []string) error {
	fs := newFlagSet("daemon serve")
	if _, err := parseArgs(fs, args); err != nil {
		return err
	}
	p, err := paths.Resolve()
	if err != nil {
		return err
	}

	// SIGINT and SIGTERM cancel the context, which runs the same graceful
	// shutdown the API's stop request does. Anything harsher would leave the
	// socket behind for the next start to clean up.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	return daemon.Run(ctx, daemon.Options{
		Paths:     p,
		ReadyFile: daemon.ReadyFileFromEnv(),
	})
}

// cmdDaemonStop asks the coordinator to shut down.
//
// A missing coordinator is success here, and only here. `stop` is control-plane
// and repeat-safe: the operator asked for a coordinator that is not
// running, and the failed dial is the evidence there is not one. Every other
// command still treats a missing coordinator as an error, because every other
// command needs one.
//
// The two outcomes get different words even though both exit 0, because they
// are different facts and the operator may be reading a script's log rather
// than watching. A retried stop prints the acknowledgement once and then
// reports that nothing was running — which is the whole story of a successful
// retry, told accurately.
func cmdDaemonStop(args []string) error {
	fs := newFlagSet("daemon stop")
	if _, err := parseArgs(fs, args); err != nil {
		return err
	}
	c, err := newDaemonClient()
	if err != nil {
		return err
	}
	if _, err := c.Stop(context.Background()); err != nil {
		if errors.Is(err, client.ErrNotRunning) {
			fmt.Println("no coordinator was running")
			return nil
		}
		return err
	}
	fmt.Println("coordinator stopping")
	return nil
}

// cmdDaemonStatus reports the coordinator's state.
//
// Without a readable owner token it falls back to the data-free health and
// version answer, which the design explicitly permits: "a missing/unreadable token
// may still yield the data-free health/version result". That keeps `daemon
// status` useful for the one question it is most often asked — is anything
// running — without weakening the owner boundary for everything else.
func cmdDaemonStatus(args []string) error {
	fs := newFlagSet("daemon status")
	asJSON := fs.Bool("json", false, "JSON output")
	if _, err := parseArgs(fs, args); err != nil {
		return err
	}
	c, err := newDaemonClient()
	if err != nil {
		return err
	}
	ctx := context.Background()

	if !c.HasToken() {
		return reportUnauthenticatedStatus(ctx, c, *asJSON)
	}
	st, err := c.Status(ctx)
	if err != nil {
		var apiErr *client.Error
		if errors.As(err, &apiErr) && apiErr.Code() == "unauthorized" {
			return reportUnauthenticatedStatus(ctx, c, *asJSON)
		}
		return err
	}
	if *asJSON {
		return printJSON(st)
	}
	fmt.Printf("state:    running (pid %d)\n", st.PID)
	fmt.Printf("uptime:   %s\n", time.Duration(st.UptimeSeconds*float64(time.Second)).Round(time.Second))
	fmt.Printf("socket:   %s\n", st.SocketPath)
	fmt.Printf("database: %s (schema %d)\n", st.DatabasePath, st.SchemaVersion)
	fmt.Printf("api:      %s (veil %s)\n", st.APIVersion, st.VeilVersion)
	fmt.Printf("token:    generation %d\n", st.TokenGeneration)
	fmt.Printf("streams:  %d open\n", st.OpenStreams)
	fmt.Printf("channels: %d\n", st.Channels)
	return nil
}

func reportUnauthenticatedStatus(ctx context.Context, c *client.Client, asJSON bool) error {
	health, err := c.Health(ctx)
	if err != nil {
		return err
	}
	version, err := c.Version(ctx)
	if err != nil {
		return err
	}
	if asJSON {
		return printJSON(struct {
			Health  any `json:"health"`
			Version any `json:"version"`
		}{health, version})
	}
	fmt.Printf("state:    %s\n", health.Status)
	fmt.Printf("api:      %s (veil %s)\n", version.API, version.Veil)
	fmt.Println("detail:   unavailable without a readable owner token")
	return nil
}

func cmdDaemonLogs(args []string) error {
	fs := newFlagSet("daemon logs")
	lines := fs.Int("lines", 100, "how many trailing lines to print")
	if _, err := parseArgs(fs, args); err != nil {
		return err
	}
	c, err := newDaemonClient()
	if err != nil {
		return err
	}
	out, err := c.Logs(context.Background(), *lines)
	if err != nil {
		return err
	}
	for _, line := range out.Lines {
		fmt.Println(line)
	}
	return nil
}

// cmdDaemonRotateToken installs a new owner token.
//
// The new value is never printed. It is written to the token file, which is
// the only place it exists and the only place a client reads it from; echoing
// it here would put the secret in scrollback and shell history for no gain.
func cmdDaemonRotateToken(args []string) error {
	fs := newFlagSet("daemon rotate-token")
	if _, err := parseArgs(fs, args); err != nil {
		return err
	}
	c, err := newDaemonClient()
	if err != nil {
		return err
	}
	out, err := c.RotateToken(context.Background())
	if err != nil {
		return err
	}
	fmt.Printf("owner token rotated to generation %d\n", out.Generation)
	fmt.Printf("new token: %s\n", out.TokenPath)
	fmt.Println("open streams authenticated with the previous token were closed")
	if out.DurabilityWarning != "" {
		// Not an error: the rotation is in force. The operator is told because
		// only they can decide whether a token that may not survive a power
		// failure is worth rotating again on healthier storage.
		fmt.Fprintf(os.Stderr, "warning: %s\n", out.DurabilityWarning)
	}
	return nil
}

// newDaemonClient builds an API client from the resolved storage locations.
func newDaemonClient() (*client.Client, error) {
	p, err := paths.Resolve()
	if err != nil {
		return nil, err
	}
	return client.NewFromPaths(p)
}

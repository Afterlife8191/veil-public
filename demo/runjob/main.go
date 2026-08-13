// Command runjob drains one queued coordinator job using the deterministic
// fake provider, so the demo can show a job reaching a terminal state without
// a provider CLI, an API key, or a network.
//
// It exists because `veil daemon` deliberately runs with no dispatcher: the
// real Claude and Codex adapters are future work, and a scheduler wired to an
// empty provider registry would claim every queued job and mark it failed
// rather than leaving it recoverable. See the comment in
// internal/coordinator/daemon/daemon.go.
//
// This is demo scaffolding, not part of the product. It composes the shipped
// scheduler, policy gate, and store exactly as the coordinator would, and
// substitutes only the provider adapter — which is the one component that
// would otherwise reach outside the machine.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/Afterlife8191/veil-public/detect"
	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/paths"
	"github.com/Afterlife8191/veil-public/internal/coordinator/policy"
	"github.com/Afterlife8191/veil-public/internal/coordinator/provider"
	"github.com/Afterlife8191/veil-public/internal/coordinator/provider/fake"
	"github.com/Afterlife8191/veil-public/internal/coordinator/scheduler"
	"github.com/Afterlife8191/veil-public/internal/coordinator/store"
)

func main() {
	channel := flag.String("channel", "", "channel name to drain")
	reply := flag.String("reply", "done", "message the fake agent posts back")
	flag.Parse()
	if *channel == "" {
		fmt.Fprintln(os.Stderr, "runjob: --channel is required")
		os.Exit(2)
	}
	if err := run(*channel, *reply); err != nil {
		fmt.Fprintln(os.Stderr, "runjob:", err)
		os.Exit(1)
	}
}

func run(channelName, reply string) error {
	ctx := context.Background()

	p, err := paths.Resolve()
	if err != nil {
		return err
	}
	// SkipMigrate: this tool must never alter a database the coordinator owns.
	st, err := store.OpenWith(ctx, store.Options{Path: p.DB, SkipMigrate: true})
	if err != nil {
		return fmt.Errorf("open %s: %w", p.DB, err)
	}
	defer st.Close()

	ch, err := st.ChannelByName(ctx, model.Name(channelName))
	if err != nil {
		return err
	}
	bindings, err := st.ListBindings(ctx, ch.ID)
	if err != nil {
		return err
	}
	if len(bindings) == 0 {
		return errors.New("channel has no agents")
	}

	adapter := fake.New()
	sched, err := scheduler.New(scheduler.Options{
		Store:        st,
		Adapters:     provider.Registry{model.ProviderClaude: adapter},
		Gate:         policy.NewGate(detect.BuiltinRules()),
		PollInterval: 20 * time.Millisecond,
	})
	if err != nil {
		return err
	}

	ran := 0
	for _, b := range bindings {
		adapter.Script(b.ID, fake.Turn{Message: reply})
		step, err := sched.RunOnce(ctx, b.ID)
		if err != nil {
			return fmt.Errorf("run %s: %w", b.Role, err)
		}
		if !step.Ran {
			why := "no queued work"
			if step.Claim.Deferred != "" {
				why = fmt.Sprintf("deferred: %s", step.Claim.Deferred)
			}
			fmt.Printf("  %-10s nothing to run (%s)\n", b.Role, why)
			continue
		}
		ran++
		fmt.Printf("  %-10s job %s -> %s\n", b.Role, short(step.Job.ID), step.Outcome)
	}
	if ran == 0 {
		return errors.New("no queued work was claimed")
	}
	return nil
}

func short(id model.ID) string {
	s := id.String()
	if len(s) > 8 {
		return s[:8]
	}
	return s
}

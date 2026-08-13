package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/httpapi"
	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

func jobUsage() {
	fmt.Fprint(os.Stderr, `veil job - durable work items

usage: veil job <subcommand> [flags]

  list [--state <state>]            show a channel's jobs
  show <job-id>                     show one job
  approve <job-id>                  start work that was waiting for approval
  reject <job-id>                   refuse it; rejection is terminal
  retry <job-id>                    re-queue work that stopped without a result
  cancel <job-id>                   cancel it, interrupting a running turn
  override <job-id> --reason <text> release a policy quarantine

A quarantined job held by policy can be released with an audited reason. One
held by a chain limit is terminal: continuing it needs a new message.
`)
}

func cmdJob(args []string) error {
	if len(args) == 0 {
		jobUsage()
		return errors.New("job: subcommand required")
	}
	sub, rest := args[0], args[1:]
	switch sub {
	case "list":
		return cmdJobList(rest)
	case "show":
		return cmdJobShow(rest)
	case "approve", "reject", "retry", "cancel":
		return cmdJobAction(sub, rest)
	case "override":
		return cmdJobOverride(rest)
	default:
		jobUsage()
		return fmt.Errorf("job: unknown subcommand %q", sub)
	}
}

func cmdJobList(args []string) error {
	fs := newFlagSet("job list")
	channel := channelFlag(fs)
	state := fs.String("state", "", "filter by lifecycle state")
	asJSON := fs.Bool("json", false, "JSON output")
	if _, err := parseArgs(fs, args); err != nil {
		return err
	}
	if *state != "" {
		// Validated here as well as at the API so a typo costs a round trip and
		// an error naming the legal values, rather than an empty list that
		// reads like "no such work".
		if _, err := model.ParseJobState(*state); err != nil {
			return err
		}
	}
	c, ref, err := resolvedChannel(*channel)
	if err != nil {
		return err
	}
	jobs, err := c.ListJobs(context.Background(), ref, *state)
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(jobs)
	}
	if len(jobs) == 0 {
		fmt.Println("no jobs")
		return nil
	}
	for _, j := range jobs {
		printJobLine(j)
	}
	return nil
}

func cmdJobShow(args []string) error {
	fs := newFlagSet("job show")
	asJSON := fs.Bool("json", false, "JSON output")
	positional, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 1 {
		return errors.New("job show: exactly one job id is required")
	}
	c, err := coordinatorClient()
	if err != nil {
		return err
	}
	job, err := c.Job(context.Background(), positional[0])
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(job)
	}
	fmt.Printf("job:        %s\n", job.ID)
	fmt.Printf("state:      %s%s\n", job.State, quarantineSuffix(job))
	fmt.Printf("kind:       %s\n", job.Kind)
	fmt.Printf("priority:   %s\n", job.Priority)
	fmt.Printf("chain:      %s (depth %d)\n", job.ChainID, job.HandoffDepth)
	fmt.Printf("binding:    %s\n", job.BindingID)
	fmt.Printf("created:    %s\n", job.CreatedAt.Format(time.RFC3339))
	fmt.Printf("updated:    %s\n", job.UpdatedAt.Format(time.RFC3339))
	return nil
}

func cmdJobAction(action string, args []string) error {
	fs := newFlagSet("job " + action)
	positional, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 1 {
		return fmt.Errorf("job %s: exactly one job id is required", action)
	}
	id := positional[0]

	c, err := coordinatorClient()
	if err != nil {
		return err
	}
	ctx := context.Background()
	var out httpapi.JobActionView
	switch action {
	case "approve":
		out, _, err = c.ApproveJob(ctx, id, newKey())
	case "reject":
		out, _, err = c.RejectJob(ctx, id, newKey())
	case "retry":
		// the design: retry creates a new attempt under the same job after warning
		// that prior side effects may already exist. The warning is the
		// operator's to weigh, so it is printed rather than confirmed — a
		// prompt would make the command unusable from a script.
		fmt.Println("note: a retry re-runs the turn; side effects from the previous attempt may already exist")
		out, _, err = c.RetryJob(ctx, id, newKey())
	case "cancel":
		out, _, err = c.CancelJob(ctx, id, newKey())
	}
	if err != nil {
		return err
	}
	reportJobAction(action, out)
	return nil
}

func cmdJobOverride(args []string) error {
	fs := newFlagSet("job override")
	reason := fs.String("reason", "", "audited justification (required)")
	positional, err := parseArgs(fs, args)
	if err != nil {
		return err
	}
	if len(positional) != 1 {
		return errors.New("job override: exactly one job id is required")
	}
	if *reason == "" {
		return errors.New("job override: --reason is required and is recorded in the audit trail")
	}
	c, err := coordinatorClient()
	if err != nil {
		return err
	}
	out, _, err := c.OverrideJob(context.Background(), positional[0], *reason, newKey())
	if err != nil {
		return err
	}
	reportJobAction("override", out)
	return nil
}

func reportJobAction(action string, out httpapi.JobActionView) {
	if out.Interrupted {
		// The job is still running: the turn's own completion records the
		// outcome, so reporting "cancelled" here would be a state the operator
		// could not yet observe.
		fmt.Printf("job %s: interrupt sent to the running turn; watch the channel for its outcome\n", out.Job.ID)
		return
	}
	fmt.Printf("job %s: %s -> %s%s\n", out.Job.ID, action, out.Job.State, quarantineSuffix(out.Job))
}

func quarantineSuffix(j httpapi.JobView) string {
	if j.QuarantineCause == "" {
		return ""
	}
	return "(" + j.QuarantineCause + ")"
}

func printJobLine(j httpapi.JobView) {
	fmt.Printf("%s  %-22s %-8s %s\n",
		j.ID, j.State+quarantineSuffix(j), j.Priority, j.Kind)
}

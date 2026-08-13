package store

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// rolloverOn builds a rollover request charged to a chain.
func rolloverOn(b model.Binding, chainID model.ID, depth int) CreateSystemJobRequest {
	return CreateSystemJobRequest{
		BindingID: b.ID, Task: model.SystemTaskRolloverSummary,
		ChainID: chainID, HandoffDepth: depth,
		Reason: "context threshold reached",
	}
}

func TestCreateSystemJobReservesChainSlotAndQueues(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	root := f.ownerSay(t, "start the work", mentionTo(f.builder, "work"))
	chainID := root.Message.ChainID
	before, err := f.s.Chain(ctx, chainID)
	if err != nil {
		t.Fatalf("Chain: %v", err)
	}

	job, replayed, err := f.s.CreateSystemJob(ctx, rolloverOn(f.builder, chainID, 0))
	if err != nil {
		t.Fatalf("CreateSystemJob: %v", err)
	}
	if replayed {
		t.Fatal("a first creation must not report a replay")
	}
	if job.Kind != model.JobKindSystem {
		t.Fatalf("kind = %s", job.Kind)
	}
	if job.SystemTask != model.SystemTaskRolloverSummary {
		t.Fatalf("system task = %q; the scheduler could not tell what to run", job.SystemTask)
	}
	if job.OriginMentionID != "" {
		t.Fatal("a system job must not claim a mention")
	}
	// the design and the design: owner-authority coordinator work bypasses
	// awaiting_approval even in a manual channel.
	if job.State != model.JobQueued {
		t.Fatalf("state = %s, want queued", job.State)
	}
	if job.ChainID != chainID {
		t.Fatalf("chain = %s, want the triggering job's chain %s", job.ChainID, chainID)
	}

	after, err := f.s.Chain(ctx, chainID)
	if err != nil {
		t.Fatalf("Chain: %v", err)
	}
	if after.JobCount != before.JobCount+1 {
		t.Fatalf("chain job count %d -> %d; the slot was not reserved",
			before.JobCount, after.JobCount)
	}

	events, err := f.s.JobEvents(ctx, job.ID)
	if err != nil {
		t.Fatalf("JobEvents: %v", err)
	}
	if len(events) != 1 || events[0].Reason != "context threshold reached" {
		t.Fatalf("creation audit = %+v", events)
	}
	if events[0].ActorType != model.AuthorSystem {
		t.Fatalf("actor = %s, want system", events[0].ActorType)
	}
}

// A system job bypasses approval even where an agent mention would wait, which
// is what "owner-authority coordinator work" means.
func TestSystemJobQueuesInAManualChannel(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	if _, _, err := f.s.SetDispatchMode(ctx, f.ch.ID, model.DispatchManual, ""); err != nil {
		t.Fatalf("SetDispatchMode: %v", err)
	}

	root := f.ownerSay(t, "start", mentionTo(f.builder, "work"))
	job, _, err := f.s.CreateSystemJob(ctx, rolloverOn(f.builder, root.Message.ChainID, 0))
	if err != nil {
		t.Fatalf("CreateSystemJob: %v", err)
	}
	if job.State != model.JobQueued {
		t.Fatalf("state = %s in a manual channel, want queued", job.State)
	}
}

// A rollover exists to make the very turn that triggered it viable, so it must
// not queue behind that turn.
func TestSystemJobIsClaimedBeforeQueuedMentionWork(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	root := f.ownerSay(t, "start", mentionTo(f.builder, "work"))
	mentionJob := root.Jobs[0]

	system, _, err := f.s.CreateSystemJob(ctx, rolloverOn(f.builder, root.Message.ChainID, 0))
	if err != nil {
		t.Fatalf("CreateSystemJob: %v", err)
	}

	claim, err := f.s.ClaimNextJob(ctx, f.builder.ID)
	if err != nil {
		t.Fatalf("ClaimNextJob: %v", err)
	}
	if !claim.Claimed {
		t.Fatalf("nothing claimed (deferred: %q)", claim.Deferred)
	}
	if claim.Job.ID != system.ID {
		t.Fatalf("claimed %s, want the rollover %s before the mention job %s",
			claim.Job.ID, system.ID, mentionJob.ID)
	}
}

// the design: pause prevents all new starts. A system job is not exempt — it stays
// queued rather than being refused at creation.
func TestSystemJobStaysQueuedWhileTheChannelIsPaused(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	root := f.ownerSay(t, "start", mentionTo(f.builder, "work"))

	if _, _, err := f.s.SetChannelLifecycle(ctx, f.ch.ID, model.ChannelPaused, ""); err != nil {
		t.Fatalf("SetChannelLifecycle: %v", err)
	}
	job, _, err := f.s.CreateSystemJob(ctx, rolloverOn(f.builder, root.Message.ChainID, 0))
	if err != nil {
		t.Fatalf("CreateSystemJob on a paused channel: %v", err)
	}
	if job.State != model.JobQueued {
		t.Fatalf("state = %s, want queued", job.State)
	}

	claim, err := f.s.ClaimNextJob(ctx, f.builder.ID)
	if err != nil {
		t.Fatalf("ClaimNextJob: %v", err)
	}
	if claim.Claimed {
		t.Fatal("a paused channel started coordinator work")
	}
	if claim.Deferred != DeferChannelPaused {
		t.Fatalf("Deferred = %q, want %q", claim.Deferred, DeferChannelPaused)
	}
}

// the design: a rollover that cannot reserve its chain slot or its summary turn blocks
// for owner action. It must refuse rather than quarantine — quarantined(limit)
// is terminal, so a quarantined rollover would leave the binding permanently
// over its context threshold with no owner action able to clear it.
func TestSystemJobRefusesWithoutCapacity(t *testing.T) {
	ctx := context.Background()

	t.Run("chain job count is spent", func(t *testing.T) {
		f := newFixture(t)
		limits := model.DefaultLimits()
		limits.MaxJobsPerChain = 1
		ch, _, err := f.s.CreateChannel(ctx, CreateChannelRequest{
			Name: "tight", Root: "/p/tight", DispatchMode: model.DispatchAuto, Limits: limits,
		})
		if err != nil {
			t.Fatalf("CreateChannel: %v", err)
		}
		b, _, err := f.s.CreateBinding(ctx, CreateBindingRequest{
			ChannelID: ch.ID, Role: "builder", Provider: model.ProviderCodex,
			Executable: "/usr/bin/codex", Config: ConfigRevisionFields{Profile: model.ProfileWorkspace},
		})
		if err != nil {
			t.Fatalf("CreateBinding: %v", err)
		}
		root, _, err := f.s.AppendMessage(ctx, AppendMessageRequest{
			ChannelID: ch.ID, AuthorType: model.AuthorHuman, Body: "start",
			Mentions: []MentionRequest{mentionTo(b, "work")},
		})
		if err != nil {
			t.Fatalf("AppendMessage: %v", err)
		}

		_, _, err = f.s.CreateSystemJob(ctx, rolloverOn(b, root.Message.ChainID, 0))
		if !errors.Is(err, ErrNoCapacity) {
			t.Fatalf("err = %v, want ErrNoCapacity", err)
		}
		if !strings.Contains(err.Error(), "job slots") {
			t.Fatalf("error %q should name the shortage", err)
		}

		// Nothing was written: the chain slot was not consumed by the refusal.
		chain, err := f.s.Chain(ctx, root.Message.ChainID)
		if err != nil {
			t.Fatalf("Chain: %v", err)
		}
		if chain.JobCount != 1 {
			t.Fatalf("chain job count = %d; a refused reservation must consume nothing", chain.JobCount)
		}
	})

	t.Run("handoff depth is over the limit", func(t *testing.T) {
		f := newFixture(t)
		root := f.ownerSay(t, "start", mentionTo(f.builder, "work"))
		_, _, err := f.s.CreateSystemJob(ctx,
			rolloverOn(f.builder, root.Message.ChainID, f.ch.Limits.MaxHandoffDepth+1))
		if !errors.Is(err, ErrNoCapacity) {
			t.Fatalf("err = %v, want ErrNoCapacity", err)
		}
	})

	t.Run("the hourly turn budget is spent", func(t *testing.T) {
		limits := model.DefaultLimits()
		limits.HourlyTurnBudget = 1
		bf := newBudgetFixture(t, limits)
		bf.runTurn(t, bf.builder, 10, 10)

		root := bf.ownerSay(t, "start", mentionTo(bf.builder, "work"))
		_, _, err := bf.s.CreateSystemJob(ctx, rolloverOn(bf.builder, root.Message.ChainID, 0))
		if !errors.Is(err, ErrNoCapacity) {
			t.Fatalf("err = %v, want ErrNoCapacity", err)
		}
		if !strings.Contains(err.Error(), "turn budget") {
			t.Fatalf("error %q should name the spent budget", err)
		}
	})

	t.Run("the binding's queue is full", func(t *testing.T) {
		f := newFixture(t)
		limits := model.DefaultLimits()
		limits.MaxQueuedPerBinding = 1
		ch, _, err := f.s.CreateChannel(ctx, CreateChannelRequest{
			Name: "shallow", Root: "/p/shallow", DispatchMode: model.DispatchAuto, Limits: limits,
		})
		if err != nil {
			t.Fatalf("CreateChannel: %v", err)
		}
		b, _, err := f.s.CreateBinding(ctx, CreateBindingRequest{
			ChannelID: ch.ID, Role: "builder", Provider: model.ProviderCodex,
			Executable: "/usr/bin/codex", Config: ConfigRevisionFields{Profile: model.ProfileWorkspace},
		})
		if err != nil {
			t.Fatalf("CreateBinding: %v", err)
		}
		root, _, err := f.s.AppendMessage(ctx, AppendMessageRequest{
			ChannelID: ch.ID, AuthorType: model.AuthorHuman, Body: "start",
			Mentions: []MentionRequest{mentionTo(b, "work")},
		})
		if err != nil {
			t.Fatalf("AppendMessage: %v", err)
		}

		_, _, err = f.s.CreateSystemJob(ctx, rolloverOn(b, root.Message.ChainID, 0))
		if !errors.Is(err, ErrNoCapacity) {
			t.Fatalf("err = %v, want ErrNoCapacity", err)
		}
	})
}

// Charging coordinator work to another project's chain would let one channel
// spend another's budget.
func TestSystemJobRefusesACrossChannelChain(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	other, _, err := f.s.CreateChannel(ctx, CreateChannelRequest{
		Name: "project-b", Root: "/p/project-b", DispatchMode: model.DispatchAuto,
	})
	if err != nil {
		t.Fatalf("CreateChannel: %v", err)
	}
	foreign, _, err := f.s.AppendMessage(ctx, AppendMessageRequest{
		ChannelID: other.ID, AuthorType: model.AuthorHuman, Body: "elsewhere",
	})
	if err != nil {
		t.Fatalf("AppendMessage: %v", err)
	}

	_, _, err = f.s.CreateSystemJob(ctx, rolloverOn(f.builder, foreign.Message.ChainID, 0))
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("err = %v, want ErrConflict", err)
	}
}

func TestSystemJobRejectsAnUnknownTask(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	root := f.ownerSay(t, "start", mentionTo(f.builder, "work"))

	req := rolloverOn(f.builder, root.Message.ChainID, 0)
	req.Task = model.SystemTask("compact")
	if _, _, err := f.s.CreateSystemJob(ctx, req); !errors.Is(err, model.ErrInvalidEnum) {
		t.Fatalf("err = %v, want an invalid-enum refusal", err)
	}
}

// A retried creation must reserve one slot, not two.
func TestSystemJobCreationIsIdempotent(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	root := f.ownerSay(t, "start", mentionTo(f.builder, "work"))

	req := rolloverOn(f.builder, root.Message.ChainID, 0)
	req.Key = "rollover-key-1"

	first, replayed, err := f.s.CreateSystemJob(ctx, req)
	if err != nil || replayed {
		t.Fatalf("first create: %+v replayed=%v err=%v", first, replayed, err)
	}
	second, replayed, err := f.s.CreateSystemJob(ctx, req)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if !replayed {
		t.Fatal("the second creation was not reported as a replay")
	}
	if second.ID != first.ID {
		t.Fatalf("replay produced a different job: %s vs %s", second.ID, first.ID)
	}

	chain, err := f.s.Chain(ctx, root.Message.ChainID)
	if err != nil {
		t.Fatalf("Chain: %v", err)
	}
	// One mention job plus one rollover.
	if chain.JobCount != 2 {
		t.Fatalf("chain job count = %d, want 2; the replay reserved a second slot", chain.JobCount)
	}
}

// A key reused for a different rollover must be refused rather than answered
// with the earlier job.
func TestSystemJobKeyReuseIsRefused(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	root := f.ownerSay(t, "start", mentionTo(f.builder, "work"))

	req := rolloverOn(f.builder, root.Message.ChainID, 0)
	req.Key = "rollover-key-2"
	if _, _, err := f.s.CreateSystemJob(ctx, req); err != nil {
		t.Fatalf("first create: %v", err)
	}

	other := req
	other.BindingID = f.reviewer.ID
	if _, _, err := f.s.CreateSystemJob(ctx, other); !errors.Is(err, ErrKeyReused) {
		t.Fatalf("err = %v, want ErrKeyReused", err)
	}
}

// The database refuses the pairing too, so no future caller can reach a system
// job with no task or a mention job carrying one (migration 4).
func TestSystemTaskPairingIsRefusedBySchema(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	root := f.ownerSay(t, "start", mentionTo(f.builder, "work"))

	// The mention-job case needs an unused mention of its own. Passing NULL
	// would fail the *existing* origin_mention_id pairing first, and reusing an
	// already-attached mention would fail its UNIQUE index first — either way
	// the test would pass while proving nothing about the new constraint. This
	// is the store layer's masked-assertion trap.
	unrouted := f.ownerSay(t, "@nobody are you there", MentionRequest{
		TargetRole:        "nobody",
		Task:              "nothing",
		RequestedPriority: model.PriorityNormal,
		EffectivePriority: model.PriorityNormal,
		Resolution:        model.ResolutionUnknownRole,
		ResolutionDetail:  "no binding for role \"nobody\"",
	})
	freeMention := unrouted.Mentions[0]
	if freeMention.JobID != "" {
		t.Fatalf("test setup: mention %s already carries a job", freeMention.ID)
	}

	cases := []struct {
		name    string
		kind    string
		mention any
		task    any
	}{
		{"system job with no task", "system", nil, nil},
		{"system job with an unknown task", "system", nil, "compact"},
		{"mention job carrying a task", "mention", freeMention.ID, "rollover_summary"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := f.s.db.ExecContext(ctx, `INSERT INTO jobs
				(id,channel_id,binding_id,kind,chain_id,handoff_depth,origin_mention_id,
				 system_task,state,priority,queue_seq,created_at,updated_at)
				VALUES (?,?,?,?,?,0,?,?,'queued','normal',9999,'t','t')`,
				model.NewID(), f.ch.ID, f.builder.ID, tc.kind, root.Message.ChainID,
				tc.mention, tc.task)
			if err == nil {
				t.Fatal("the schema accepted a job whose kind and task disagree")
			}
			if !strings.Contains(err.Error(), "system_task") {
				t.Fatalf("err = %v; the system_task constraint should be what refused this", err)
			}
		})
	}
}

package store

import (
	"context"
	"testing"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// A claim that returns nothing is otherwise indistinguishable from an empty
// queue, and the states an operator most needs to tell apart — paused,
// throttled, disabled, and waiting on a blocked worker — all look like
// idleness. The store decides which is true because only the store can decide
// it in the same transaction as the claim.
func TestClaimDeferReasons(t *testing.T) {
	ctx := context.Background()

	t.Run("an empty queue defers nothing", func(t *testing.T) {
		f := newFixture(t)
		claim, err := f.s.ClaimNextJob(ctx, f.builder.ID)
		if err != nil {
			t.Fatalf("ClaimNextJob: %v", err)
		}
		if claim.Claimed || claim.Queued != 0 || claim.Deferred != DeferNone {
			t.Fatalf("claim = %+v, want an idle binding with nothing withheld", claim)
		}
	})

	t.Run("a busy binding reports itself busy", func(t *testing.T) {
		f := newFixture(t)
		f.ownerSay(t, "first", mentionTo(f.builder, "one"))
		f.ownerSay(t, "second", mentionTo(f.builder, "two"))

		if _, ok, err := claimNext(ctx, f.s, f.builder.ID); err != nil || !ok {
			t.Fatalf("first claim: ok=%v err=%v", ok, err)
		}
		claim, err := f.s.ClaimNextJob(ctx, f.builder.ID)
		if err != nil {
			t.Fatalf("ClaimNextJob: %v", err)
		}
		if claim.Claimed {
			t.Fatal("a binding with an active job claimed a second one")
		}
		if claim.Deferred != DeferBindingBusy {
			t.Fatalf("Deferred = %q, want %q", claim.Deferred, DeferBindingBusy)
		}
		if claim.Queued != 1 {
			t.Fatalf("Queued = %d, want the one job still waiting", claim.Queued)
		}
	})

	t.Run("a paused channel reports the pause", func(t *testing.T) {
		f := newFixture(t)
		f.ownerSay(t, "work", mentionTo(f.builder, "one"))
		if _, _, err := f.s.SetChannelLifecycle(ctx, f.ch.ID, model.ChannelPaused, ""); err != nil {
			t.Fatalf("SetChannelLifecycle: %v", err)
		}

		claim, err := f.s.ClaimNextJob(ctx, f.builder.ID)
		if err != nil {
			t.Fatalf("ClaimNextJob: %v", err)
		}
		if claim.Claimed {
			t.Fatal("a paused channel started work")
		}
		if claim.Deferred != DeferChannelPaused {
			t.Fatalf("Deferred = %q, want %q", claim.Deferred, DeferChannelPaused)
		}

		// the design: pause prevents starts without cancelling; resuming releases the
		// queue in its original order.
		if _, _, err := f.s.SetChannelLifecycle(ctx, f.ch.ID, model.ChannelActive, ""); err != nil {
			t.Fatalf("SetChannelLifecycle: %v", err)
		}
		claim, err = f.s.ClaimNextJob(ctx, f.builder.ID)
		if err != nil || !claim.Claimed {
			t.Fatalf("resume did not release the queue: %+v %v", claim, err)
		}
	})

	t.Run("a disabled binding keeps its queue", func(t *testing.T) {
		f := newFixture(t)
		f.ownerSay(t, "work", mentionTo(f.builder, "one"))
		if _, _, err := f.s.SetBindingEnabled(ctx, f.builder.ID, false, ""); err != nil {
			t.Fatalf("SetBindingEnabled: %v", err)
		}

		claim, err := f.s.ClaimNextJob(ctx, f.builder.ID)
		if err != nil {
			t.Fatalf("ClaimNextJob: %v", err)
		}
		if claim.Claimed {
			t.Fatal("a disabled binding started work")
		}
		if claim.Deferred != DeferBindingDisabled {
			t.Fatalf("Deferred = %q, want %q", claim.Deferred, DeferBindingDisabled)
		}
		if claim.Queued != 1 {
			t.Fatalf("Queued = %d; a disabled binding must keep its queue", claim.Queued)
		}
	})

	// the design: a binding whose recorded child could not be proven dead or safely
	// identified starts no further work until a human reconciles it.
	t.Run("a blocked worker stops the binding taking work", func(t *testing.T) {
		f := newFixture(t)
		f.ownerSay(t, "work", mentionTo(f.builder, "one"))
		for _, to := range []model.WorkerState{model.WorkerStarting, model.WorkerBlocked} {
			if err := f.s.SetWorkerState(ctx, f.builder.ID, to); err != nil {
				t.Fatalf("SetWorkerState %s: %v", to, err)
			}
		}

		claim, err := f.s.ClaimNextJob(ctx, f.builder.ID)
		if err != nil {
			t.Fatalf("ClaimNextJob: %v", err)
		}
		if claim.Claimed {
			t.Fatal("a blocked binding started work")
		}
		if claim.Deferred != DeferWorkerUnavailable {
			t.Fatalf("Deferred = %q, want %q", claim.Deferred, DeferWorkerUnavailable)
		}
	})
}

// The gates are ordered so an operator is told the first thing that is actually
// wrong. A busy binding says "busy" even when the channel is also paused,
// because the running turn is what is happening and pause did not stop it.
func TestClaimDeferOrderReportsTheOperativeReason(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	f.ownerSay(t, "first", mentionTo(f.builder, "one"))
	f.ownerSay(t, "second", mentionTo(f.builder, "two"))
	if _, ok, err := claimNext(ctx, f.s, f.builder.ID); err != nil || !ok {
		t.Fatalf("first claim: ok=%v err=%v", ok, err)
	}
	if _, _, err := f.s.SetChannelLifecycle(ctx, f.ch.ID, model.ChannelPaused, ""); err != nil {
		t.Fatalf("SetChannelLifecycle: %v", err)
	}

	claim, err := f.s.ClaimNextJob(ctx, f.builder.ID)
	if err != nil {
		t.Fatalf("ClaimNextJob: %v", err)
	}
	if claim.Deferred != DeferBindingBusy {
		t.Fatalf("Deferred = %q, want %q: the running turn is the operative fact",
			claim.Deferred, DeferBindingBusy)
	}
}

// the design lists a maximum number of queued jobs per binding among the safety
// limits, and the design says exceeding a limit moves the job to quarantined(limit)
// rather than letting it disappear.
//
// This is deliberately different from the hourly budget, which throttles: a
// budgeted job already exists and waits for the window to roll, while a job
// over the queue bound is being created now and has nowhere to wait.
func TestQueueDepthLimitQuarantinesWithoutExhaustingTheChain(t *testing.T) {
	ctx := context.Background()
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
	say := func(body string) AppendMessageResult {
		res, _, err := f.s.AppendMessage(ctx, AppendMessageRequest{
			ChannelID: ch.ID, AuthorType: model.AuthorHuman, Body: body,
			Mentions: []MentionRequest{mentionTo(b, "work")},
		})
		if err != nil {
			t.Fatalf("AppendMessage: %v", err)
		}
		return res
	}

	first := say("one")
	if first.Jobs[0].State != model.JobQueued {
		t.Fatalf("first job = %s, want queued", first.Jobs[0].State)
	}

	second := say("two")
	job := second.Jobs[0]
	if job.State != model.JobQuarantined {
		t.Fatalf("second job = %s, want quarantined", job.State)
	}
	if job.QuarantineCause != model.QuarantineLimit {
		t.Fatalf("cause = %q, want %q", job.QuarantineCause, model.QuarantineLimit)
	}
	if second.Mentions[0].Resolution != model.ResolutionQuarantinedLimit {
		t.Fatalf("resolution = %q, want quarantined_limit", second.Mentions[0].Resolution)
	}
	// A binding's queue drains; the chain is untouched by the fact that it was
	// momentarily full, so marking the chain exhausted would be a lie that
	// permanently stops unrelated work under the same human root.
	if second.ChainExhausted {
		t.Fatal("a full queue exhausted the chain; only depth and job count do that")
	}
	chain, err := f.s.Chain(ctx, second.Message.ChainID)
	if err != nil {
		t.Fatalf("Chain: %v", err)
	}
	if chain.State != model.ChainActive {
		t.Fatalf("chain state = %s, want active", chain.State)
	}

	events, err := f.s.JobEvents(ctx, job.ID)
	if err != nil {
		t.Fatalf("JobEvents: %v", err)
	}
	if len(events) == 0 || events[0].Reason == "created" {
		t.Fatalf("the quarantine must record why: %+v", events)
	}
}

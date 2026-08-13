package store

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// clock is a manually advanced time source.
//
// The hourly budget is the first thing in the store whose answer depends on
// when it is asked, and a test that waited for a real hour to pass would not be
// a test. Advancing an injected clock makes "the window rolled" a state the
// test creates.
type clock struct{ t time.Time }

func (c *clock) now() time.Time      { return c.t }
func (c *clock) add(d time.Duration) { c.t = c.t.Add(d) }

type budgetFixture struct {
	*fixture
	clk *clock
}

func newBudgetFixture(t *testing.T, limits model.Limits) *budgetFixture {
	t.Helper()
	ctx := context.Background()
	clk := &clock{t: time.Date(2026, 8, 7, 12, 0, 0, 0, time.UTC)}

	s, err := OpenWith(ctx, Options{
		Path: filepath.Join(t.TempDir(), "veil.db"),
		Now:  clk.now,
	})
	if err != nil {
		t.Fatalf("OpenWith: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })

	ch, _, err := s.CreateChannel(ctx, CreateChannelRequest{
		Name: "project-a", Root: "/p/project-a", DispatchMode: model.DispatchAuto, Limits: limits,
	})
	if err != nil {
		t.Fatalf("CreateChannel: %v", err)
	}
	mk := func(role model.Name, p model.Provider) model.Binding {
		b, _, err := s.CreateBinding(ctx, CreateBindingRequest{
			ChannelID: ch.ID, Role: role, Provider: p, Executable: "/usr/bin/" + string(p),
			Config: ConfigRevisionFields{Profile: model.ProfileWorkspace},
		})
		if err != nil {
			t.Fatalf("CreateBinding %s: %v", role, err)
		}
		return b
	}
	f := &fixture{s: s, ch: ch, builder: mk("builder", model.ProviderCodex),
		reviewer: mk("reviewer", model.ProviderClaude)}
	return &budgetFixture{fixture: f, clk: clk}
}

// runTurn drives one job all the way through a successful provider turn.
func (f *budgetFixture) runTurn(t *testing.T, b model.Binding, in, out int64) {
	t.Helper()
	ctx := context.Background()

	f.ownerSay(t, "@"+b.Role.String()+" go", mentionTo(b, "go"))
	claim, err := f.s.ClaimNextJob(ctx, b.ID)
	if err != nil {
		t.Fatalf("ClaimNextJob: %v", err)
	}
	if !claim.Claimed {
		t.Fatalf("nothing claimed for %s (deferred: %q)", b.Role, claim.Deferred)
	}
	attempt, _, err := f.s.StartAttempt(ctx, StartAttemptRequest{JobID: claim.Job.ID})
	if err != nil {
		t.Fatalf("StartAttempt: %v", err)
	}
	if err := f.s.AcknowledgeAttempt(ctx, attempt.ID, model.ProcessIdentity{}); err != nil {
		t.Fatalf("AcknowledgeAttempt: %v", err)
	}
	if _, _, err := f.s.CompleteAttempt(ctx, CompleteAttemptRequest{
		AttemptID:         attempt.ID,
		AttemptState:      model.AttemptCompleted,
		JobState:          model.JobCompleted,
		ProviderSessionID: model.ProviderSessionID("session-" + string(b.Role) + "-" + attempt.ID.String()[:8]),
		Usage: model.Usage{
			InputTokens: in, OutputTokens: out,
			// Deliberately large cache counters: they are recorded and must
			// not be charged, because their relationship to the input count
			// differs per provider (model.Budget, an early spike bug).
			CacheCreateTokens: 100_000, CacheReadTokens: 100_000,
			Available: map[string]bool{
				"input": true, "output": true, "cache_create": true, "cache_read": true,
			},
		},
		Result: &AttemptResultMessage{Body: "done"},
	}); err != nil {
		t.Fatalf("CompleteAttempt: %v", err)
	}
}

func TestChannelBudgetIsNotMeasuredWhenUnconfigured(t *testing.T) {
	f := newBudgetFixture(t, model.Limits{})
	f.runTurn(t, f.builder, 500, 500)

	got, err := f.s.ChannelBudget(context.Background(), f.ch.ID)
	if err != nil {
		t.Fatalf("ChannelBudget: %v", err)
	}
	if got.TurnLimit != 0 || got.TokenLimit != 0 {
		t.Fatalf("unconfigured channel reports limits %+v", got)
	}
	if got.Exhausted() {
		t.Fatal("an unbudgeted channel can never be exhausted")
	}
	// The measurement is skipped entirely, which is the point: an unbudgeted
	// channel must not pay for a number nothing reads.
	if got.TurnsUsed != 0 || got.TokensUsed != 0 {
		t.Fatalf("unbudgeted channel was measured anyway: %+v", got)
	}
}

func TestChannelBudgetCountsTurnsAndChargesInputAndOutputOnly(t *testing.T) {
	ctx := context.Background()
	limits := model.DefaultLimits()
	limits.HourlyTurnBudget = 10
	limits.HourlyTokenBudget = 10_000
	f := newBudgetFixture(t, limits)

	f.runTurn(t, f.builder, 300, 200)
	f.runTurn(t, f.reviewer, 100, 400)

	got, err := f.s.ChannelBudget(ctx, f.ch.ID)
	if err != nil {
		t.Fatalf("ChannelBudget: %v", err)
	}
	if got.TurnsUsed != 2 {
		t.Fatalf("TurnsUsed = %d, want 2", got.TurnsUsed)
	}
	// 300+200+100+400. The 400_000 cache tokens across the two turns are
	// recorded on the attempts and deliberately not charged.
	if got.TokensUsed != 1000 {
		t.Fatalf("TokensUsed = %d, want 1000; cache counters must not be charged", got.TokensUsed)
	}
	if got.Exhausted() {
		t.Fatalf("budget exhausted early: %+v", got)
	}
}

// The window rolls: usage older than an hour stops counting, which is what
// makes an hourly budget a throttle rather than a permanent cap.
func TestChannelBudgetWindowRolls(t *testing.T) {
	ctx := context.Background()
	limits := model.DefaultLimits()
	limits.HourlyTurnBudget = 2
	f := newBudgetFixture(t, limits)

	f.runTurn(t, f.builder, 10, 10)
	f.runTurn(t, f.builder, 10, 10)

	got, _ := f.s.ChannelBudget(ctx, f.ch.ID)
	if !got.TurnsExhausted() {
		t.Fatalf("two turns against a budget of two should be spent: %+v", got)
	}

	f.clk.add(model.BudgetWindow + time.Minute)
	got, _ = f.s.ChannelBudget(ctx, f.ch.ID)
	if got.TurnsUsed != 0 {
		t.Fatalf("TurnsUsed = %d after the window rolled, want 0", got.TurnsUsed)
	}
	if got.Exhausted() {
		t.Fatal("the budget must recover when the window rolls")
	}
}

// A claim is a committed turn even before the supervisor starts a provider.
// Counting only attempt rows would let every binding in a channel claim against
// the same last slot and discover the overspend afterwards.
func TestClaimedButUnstartedJobCountsAgainstTheTurnBudget(t *testing.T) {
	ctx := context.Background()
	limits := model.DefaultLimits()
	limits.HourlyTurnBudget = 1
	f := newBudgetFixture(t, limits)

	// Claim for the builder without starting an attempt.
	f.ownerSay(t, "@builder go", mentionTo(f.builder, "go"))
	claim, err := f.s.ClaimNextJob(ctx, f.builder.ID)
	if err != nil || !claim.Claimed {
		t.Fatalf("ClaimNextJob: %+v %v", claim, err)
	}

	got, _ := f.s.ChannelBudget(ctx, f.ch.ID)
	if got.TurnsUsed != 1 {
		t.Fatalf("TurnsUsed = %d, want the claimed turn counted", got.TurnsUsed)
	}

	// A different binding in the same channel must now find the budget spent.
	f.ownerSay(t, "@reviewer go", mentionTo(f.reviewer, "go"))
	second, err := f.s.ClaimNextJob(ctx, f.reviewer.ID)
	if err != nil {
		t.Fatalf("ClaimNextJob: %v", err)
	}
	if second.Claimed {
		t.Fatal("two bindings both claimed against a one-turn budget")
	}
	if second.Deferred != DeferBudget {
		t.Fatalf("Deferred = %q, want %q", second.Deferred, DeferBudget)
	}
}

// Budget exhaustion throttles; it never quarantines. The held job keeps its
// place and starts once the window rolls.
func TestBudgetExhaustionHoldsTheJobRatherThanQuarantiningIt(t *testing.T) {
	ctx := context.Background()
	limits := model.DefaultLimits()
	limits.HourlyTurnBudget = 1
	f := newBudgetFixture(t, limits)

	f.runTurn(t, f.builder, 10, 10)

	held := f.ownerSay(t, "@builder again", mentionTo(f.builder, "again"))
	jobID := held.Jobs[0].ID

	claim, err := f.s.ClaimNextJob(ctx, f.builder.ID)
	if err != nil {
		t.Fatalf("ClaimNextJob: %v", err)
	}
	if claim.Claimed {
		t.Fatal("claimed a turn the budget cannot pay for")
	}
	if claim.Deferred != DeferBudget {
		t.Fatalf("Deferred = %q, want %q", claim.Deferred, DeferBudget)
	}
	if claim.Queued != 1 {
		t.Fatalf("Queued = %d, want 1", claim.Queued)
	}
	if claim.Budget.Reason() == "" {
		t.Fatal("a throttled claim must be able to say which budget is spent")
	}

	job, err := f.s.Job(ctx, jobID)
	if err != nil {
		t.Fatalf("Job: %v", err)
	}
	if job.State != model.JobQueued {
		t.Fatalf("held job is %s; an hourly budget must not quarantine", job.State)
	}

	f.clk.add(model.BudgetWindow + time.Minute)
	claim, err = f.s.ClaimNextJob(ctx, f.builder.ID)
	if err != nil {
		t.Fatalf("ClaimNextJob: %v", err)
	}
	if !claim.Claimed {
		t.Fatalf("the held job did not start after the window rolled (deferred: %q)", claim.Deferred)
	}
	if claim.Job.ID != jobID {
		t.Fatalf("claimed %s, want the held job %s", claim.Job.ID, jobID)
	}
}

func TestTokenBudgetStopsNewWork(t *testing.T) {
	ctx := context.Background()
	limits := model.DefaultLimits()
	limits.HourlyTokenBudget = 100
	f := newBudgetFixture(t, limits)

	f.runTurn(t, f.builder, 80, 40) // 120 > 100

	f.ownerSay(t, "@builder again", mentionTo(f.builder, "again"))
	claim, err := f.s.ClaimNextJob(ctx, f.builder.ID)
	if err != nil {
		t.Fatalf("ClaimNextJob: %v", err)
	}
	if claim.Claimed {
		t.Fatal("claimed a turn with the token budget already spent")
	}
	if claim.Deferred != DeferBudget {
		t.Fatalf("Deferred = %q, want %q", claim.Deferred, DeferBudget)
	}
	// The overshoot is real and stated rather than hidden: the token budget can
	// only stop the next turn, never the one that spent it.
	if claim.Budget.TokensUsed <= int64(claim.Budget.TokenLimit) {
		t.Fatalf("expected the window to have overshot, got %+v", claim.Budget)
	}
}

func TestBudgetPredicates(t *testing.T) {
	cases := []struct {
		name       string
		b          model.Budget
		turns      bool
		tokens     bool
		wantReason bool
	}{
		{name: "unbudgeted", b: model.Budget{TurnsUsed: 1000, TokensUsed: 1 << 40}},
		{name: "turns under", b: model.Budget{TurnLimit: 5, TurnsUsed: 4}},
		{name: "turns at the limit", b: model.Budget{TurnLimit: 5, TurnsUsed: 5}, turns: true, wantReason: true},
		{name: "turns over", b: model.Budget{TurnLimit: 5, TurnsUsed: 9}, turns: true, wantReason: true},
		{name: "tokens at the limit", b: model.Budget{TokenLimit: 10, TokensUsed: 10}, tokens: true, wantReason: true},
		{name: "tokens under", b: model.Budget{TokenLimit: 10, TokensUsed: 9}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.b.TurnsExhausted(); got != tc.turns {
				t.Fatalf("TurnsExhausted = %v, want %v", got, tc.turns)
			}
			if got := tc.b.TokensExhausted(); got != tc.tokens {
				t.Fatalf("TokensExhausted = %v, want %v", got, tc.tokens)
			}
			if got := tc.b.Reason() != ""; got != tc.wantReason {
				t.Fatalf("Reason() = %q, want present=%v", tc.b.Reason(), tc.wantReason)
			}
		})
	}
}

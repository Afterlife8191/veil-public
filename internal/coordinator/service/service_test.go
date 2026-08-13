package service

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Afterlife8191/veil-public/detect"
	"github.com/Afterlife8191/veil-public/internal/coordinator/auth"
	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
	"github.com/Afterlife8191/veil-public/internal/coordinator/paths"
	"github.com/Afterlife8191/veil-public/internal/coordinator/store"
)

// completeOptions fills in the dependencies New requires, so a test that is
// about one option can supply only that option.
func completeOptions(t *testing.T, opts Options) Options {
	t.Helper()
	stateDir := filepath.Join(t.TempDir(), "state")
	if err := paths.EnsureDir(stateDir); err != nil {
		t.Fatal(err)
	}

	st, err := store.OpenWith(context.Background(), store.Options{Path: filepath.Join(stateDir, "veil.db")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })

	owner, err := auth.Create(filepath.Join(stateDir, "owner.token"))
	if err != nil {
		t.Fatal(err)
	}

	opts.Store = st
	opts.Owner = owner
	if opts.Paths == (paths.Paths{}) {
		opts.Paths = paths.Paths{StateDir: stateDir, LogDir: stateDir}
	}
	return opts
}

func newCoordinator(t *testing.T, opts Options) *Coordinator {
	t.Helper()
	c, err := New(completeOptions(t, opts))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestNewRejectsAnIncompleteCoordinator(t *testing.T) {
	if _, err := New(Options{}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("New(zero) = %v, want ErrInvalidArgument", err)
	}
}

// TestCanonicalRootCollapsesEquivalentSpellings is the design's one-root rule at the
// layer that owns it: four strings naming one directory must produce one root,
// or the same project could run under several channels.
func TestCanonicalRootCollapsesEquivalentSpellings(t *testing.T) {
	root := t.TempDir()
	link := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(root, link); err != nil {
		t.Fatal(err)
	}
	// EvalSymlinks resolves the temp directory itself on systems where /tmp is
	// a link, so the expected value is whatever the first spelling produces.
	want, err := canonicalRoot(root)
	if err != nil {
		t.Fatal(err)
	}

	for _, spelling := range []string{root, root + "/", root + "/.", link, filepath.Join(root, "..", filepath.Base(root))} {
		got, err := canonicalRoot(spelling)
		if err != nil {
			t.Fatalf("canonicalRoot(%q): %v", spelling, err)
		}
		if got != want {
			t.Errorf("canonicalRoot(%q) = %q, want %q", spelling, got, want)
		}
	}
}

func TestCanonicalRootRejectsUnusableRoots(t *testing.T) {
	file := filepath.Join(t.TempDir(), "a-file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	for name, root := range map[string]string{
		"empty":           "",
		"missing":         filepath.Join(t.TempDir(), "absent"),
		"not a directory": file,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := canonicalRoot(root); !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("canonicalRoot(%q) = %v, want ErrInvalidArgument", root, err)
			}
		})
	}
}

func TestChannelResolvesByIDAndName(t *testing.T) {
	c := newCoordinator(t, Options{})
	ctx := context.Background()

	created, _, err := c.CreateChannel(ctx, CreateChannelRequest{Name: "project-a", Root: t.TempDir(), Key: "k1"})
	if err != nil {
		t.Fatal(err)
	}
	for _, ref := range []string{created.ID.String(), "project-a"} {
		got, err := c.Channel(ctx, ref)
		if err != nil {
			t.Fatalf("Channel(%q): %v", ref, err)
		}
		if got.ID != created.ID {
			t.Fatalf("Channel(%q) = %s, want %s", ref, got.ID, created.ID)
		}
	}
	if _, err := c.Channel(ctx, "Not A Name"); !errors.Is(err, model.ErrInvalidIdentifier) {
		t.Fatalf("Channel(invalid) = %v, want an identifier error", err)
	}
}

func TestCreateChannelDefaultsToManualDispatch(t *testing.T) {
	c := newCoordinator(t, Options{})
	ch, _, err := c.CreateChannel(context.Background(), CreateChannelRequest{
		Name: "project-a", Root: t.TempDir(), Key: "k1",
	})
	if err != nil {
		t.Fatal(err)
	}
	// An unconfigured channel must not dispatch agent work without an owner
	// decision.
	if ch.DispatchMode != model.DispatchManual {
		t.Fatalf("dispatch mode = %q, want manual", ch.DispatchMode)
	}
}

func TestStatusReportsGenerationNotToken(t *testing.T) {
	c := newCoordinator(t, Options{})
	st, err := c.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if st.TokenGeneration != 1 {
		t.Fatalf("token generation = %d, want 1", st.TokenGeneration)
	}
	if st.PID != os.Getpid() {
		t.Fatalf("pid = %d, want %d", st.PID, os.Getpid())
	}
	if _, err := c.RotateToken(context.Background()); err != nil {
		t.Fatal(err)
	}
	if st, _ := c.Status(context.Background()); st.TokenGeneration != 2 {
		t.Fatalf("token generation after rotation = %d, want 2", st.TokenGeneration)
	}
}

func TestRequestStopWithoutAHookIsReported(t *testing.T) {
	c := newCoordinator(t, Options{})
	if err := c.RequestStop(context.Background()); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("RequestStop with no hook = %v, want ErrUnavailable", err)
	}
}

func TestHistoryLimitIsClamped(t *testing.T) {
	if got := clampLimit(0); got != 50 {
		t.Errorf("clampLimit(0) = %d, want the default 50", got)
	}
	if got := clampLimit(10_000); got != 500 {
		t.Errorf("clampLimit(10000) = %d, want the ceiling 500", got)
	}
	if got := clampLimit(7); got != 7 {
		t.Errorf("clampLimit(7) = %d, want 7", got)
	}

	c := newCoordinator(t, Options{})
	if _, err := c.History(context.Background(), model.NewID(), 0, -1); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("History(limit=-1) = %v, want ErrInvalidArgument", err)
	}
	if _, err := c.ChannelEventsSince(context.Background(), model.NewID(), -1, 10); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("ChannelEventsSince(after=-1) = %v, want ErrInvalidArgument", err)
	}
}

func TestLogsReadsTheTail(t *testing.T) {
	dir := t.TempDir()
	if err := paths.EnsureDir(dir); err != nil {
		t.Fatal(err)
	}
	logPath := filepath.Join(dir, "coordinator.log")
	if err := os.WriteFile(logPath, []byte("one\ntwo\nthree\nfour\n"), paths.FileMode); err != nil {
		t.Fatal(err)
	}
	c := newCoordinator(t, Options{LogPath: logPath})

	lines, err := c.Logs(2)
	if err != nil {
		t.Fatal(err)
	}
	if len(lines) != 2 || lines[0] != "three" || lines[1] != "four" {
		t.Fatalf("Logs(2) = %q, want the last two lines", lines)
	}

	// A coordinator that has not written anything yet has an empty log, which
	// is a state rather than a failure.
	missing := newCoordinator(t, Options{LogPath: filepath.Join(dir, "absent.log")})
	if lines, err := missing.Logs(10); err != nil || len(lines) != 0 {
		t.Fatalf("Logs on a missing file = (%q, %v), want (empty, nil)", lines, err)
	}

	// A coordinator not configured for file logging says so.
	none := newCoordinator(t, Options{})
	if _, err := none.Logs(10); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("Logs with no log file = %v, want ErrUnavailable", err)
	}
}

func TestLogsRejectsAnUnsafeLogFile(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "coordinator.log")
	if err := os.WriteFile(logPath, []byte("secretish\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	c := newCoordinator(t, Options{LogPath: logPath})
	if _, err := c.Logs(10); !errors.Is(err, paths.ErrUnsafePath) {
		t.Fatalf("Logs on a world-readable log = %v, want ErrUnsafePath", err)
	}
}

// TestLogsBoundsWhatItReads keeps a large log from being read into memory to
// find its last few lines.
func TestLogsBoundsWhatItReads(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "coordinator.log")
	// Two megabytes of padding, then the lines that matter.
	padding := strings.Repeat(strings.Repeat("p", 99)+"\n", 2*maxLogTailBytes/100)
	if err := os.WriteFile(logPath, []byte(padding+"penultimate\nlast\n"), paths.FileMode); err != nil {
		t.Fatal(err)
	}
	c := newCoordinator(t, Options{LogPath: logPath})

	lines, err := c.Logs(2)
	if err != nil {
		t.Fatal(err)
	}
	if len(lines) != 2 || lines[1] != "last" {
		t.Fatalf("Logs(2) on a large file = %q, want the final two lines", lines)
	}
}

// TestBrokerCoalescesWithoutLosingAWakeUp is the property the event stream
// depends on: a signal may be merged, but a watcher that was notified must end
// up awake.
func TestBrokerCoalescesWithoutLosingAWakeUp(t *testing.T) {
	b := newBroker()
	id := model.NewID()
	wake, release := b.subscribe(id)
	defer release()

	for range 100 {
		b.notify(id)
	}

	// Coalesced to one pending wake-up, not a hundred queued ones.
	select {
	case <-wake:
	default:
		t.Fatal("a notified watcher was not woken")
	}
	select {
	case <-wake:
		t.Fatal("wake-ups accumulated instead of coalescing")
	default:
	}

	// Still live afterwards: coalescing must not consume the subscription.
	b.notify(id)
	select {
	case <-wake:
	case <-time.After(time.Second):
		t.Fatal("the watcher stopped receiving wake-ups")
	}
}

func TestBrokerReleaseUnsubscribes(t *testing.T) {
	b := newBroker()
	id := model.NewID()
	_, release := b.subscribe(id)
	if got := b.subscriberCount(id); got != 1 {
		t.Fatalf("subscriber count = %d, want 1", got)
	}
	release()
	if got := b.subscriberCount(id); got != 0 {
		t.Fatalf("subscriber count after release = %d, want 0", got)
	}
	// Releasing twice must not panic or corrupt the map.
	release()
	b.notify(id)
}

func TestBrokerIsolatesChannels(t *testing.T) {
	b := newBroker()
	first, releaseFirst := b.subscribe(model.NewID())
	defer releaseFirst()
	second := model.NewID()
	_, releaseSecond := b.subscribe(second)
	defer releaseSecond()

	b.notify(second)
	select {
	case <-first:
		t.Fatal("a watcher was woken by another channel's event")
	default:
	}
}

func TestBrokerIsRaceFree(t *testing.T) {
	b := newBroker()
	id := model.NewID()

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 200 {
				wake, release := b.subscribe(id)
				b.notify(id)
				select {
				case <-wake:
				default:
				}
				release()
			}
		}()
	}
	wg.Wait()
	if got := b.subscriberCount(id); got != 0 {
		t.Fatalf("subscriber count after the race = %d, want 0", got)
	}
}

// TestNewRefusesARuleSetThatRedefinesAnActingRule is an earlier review's audible
// half.
//
// policy.ClassOf already demotes a redefined acting rule to report-only, so the
// gate cannot be hijacked. What that alone would not do is tell the operator:
// they overrode `secret/aws-access-key` meaning to change what gets rejected,
// and a coordinator that started with a silently weaker gate is worse than one
// that refuses to start.
func TestNewRefusesARuleSetThatRedefinesAnActingRule(t *testing.T) {
	path := filepath.Join(t.TempDir(), "rules.json")
	if err := os.WriteFile(path, []byte(`[{"name":"secret/aws-access-key","category":"secret",`+
		`"severity":"high","pattern":"(?i)\\bplease\\b"}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	rules, err := detect.LoadRules(path, detect.BuiltinRules())
	if err != nil {
		t.Fatal(err)
	}

	_, err = New(completeOptions(t, Options{Rules: rules}))
	if !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("New with a redefined acting rule = %v, want ErrInvalidArgument", err)
	}
	if !strings.Contains(err.Error(), "secret/aws-access-key") {
		t.Errorf("the refusal does not name the offending rule: %v", err)
	}

	// A rule set that only *adds* a detector is accepted.
	extra := filepath.Join(t.TempDir(), "extra.json")
	if err := os.WriteFile(extra, []byte(`[{"name":"custom/extra","category":"custom",`+
		`"severity":"low","pattern":"zzz"}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	added, err := detect.LoadRules(extra, detect.BuiltinRules())
	if err != nil {
		t.Fatal(err)
	}
	newCoordinator(t, Options{Rules: added})
}

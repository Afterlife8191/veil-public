package store

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// TestReplayRequiresTheSameRequest is the store half of the plan.
//
// Before the request digest, a replay was decided by (operation, key) alone, so
// a key reused for a different request was answered with the earlier result and
// looked to the client exactly like a successful retry. The check has to be
// general rather than per-handler: this walks several operations to prove it is.
func TestReplayRequiresTheSameRequest(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)

	first, replayed, err := s.CreateChannel(ctx, CreateChannelRequest{
		Name: "project-a", Root: "/p/project-a", DispatchMode: model.DispatchManual, Key: "k1",
	})
	if err != nil {
		t.Fatalf("CreateChannel: %v", err)
	}
	if replayed {
		t.Fatal("the first call reported a replay")
	}

	// The same key with a different channel must be refused, not answered with
	// project-a's record.
	_, _, err = s.CreateChannel(ctx, CreateChannelRequest{
		Name: "project-b", Root: "/p/project-b", DispatchMode: model.DispatchManual, Key: "k1",
	})
	if !errors.Is(err, ErrKeyReused) {
		t.Fatalf("err = %v, want ErrKeyReused", err)
	}

	// A field the handler would have had no reason to compare counts too: this
	// is the same name and root, differing only in dispatch mode.
	_, _, err = s.CreateChannel(ctx, CreateChannelRequest{
		Name: "project-a", Root: "/p/project-a", DispatchMode: model.DispatchAuto, Key: "k1",
	})
	if !errors.Is(err, ErrKeyReused) {
		t.Fatalf("differing dispatch mode: err = %v, want ErrKeyReused", err)
	}

	// The identical request still replays, and returns the original record.
	again, replayed, err := s.CreateChannel(ctx, CreateChannelRequest{
		Name: "project-a", Root: "/p/project-a", DispatchMode: model.DispatchManual, Key: "k1",
	})
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if !replayed {
		t.Fatal("an identical repeat was not reported as a replay")
	}
	if again.ID != first.ID {
		t.Fatalf("replay returned channel %s, want %s", again.ID, first.ID)
	}

	// A refused reuse must not have created anything.
	channels, err := s.ListChannels(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(channels) != 1 {
		t.Fatalf("%d channels exist, want 1: a refused key still did work", len(channels))
	}

	// The same key is free to be used again under a different operation: the
	// record is keyed on the pair, and two operations' keys never collide.
	if _, _, err := s.SetChannelLifecycle(ctx, first.ID, model.ChannelPaused, "k1"); err != nil {
		t.Fatalf("the key was not reusable under a second operation: %v", err)
	}
	if _, _, err := s.SetChannelLifecycle(ctx, first.ID, model.ChannelActive, "k1"); !errors.Is(err, ErrKeyReused) {
		t.Fatalf("err = %v, want ErrKeyReused for a differing lifecycle", err)
	}
}

// TestReplayRejectsAcrossJobActions covers the lifecycle operations, whose
// request is arguments rather than a struct. Reusing one job's key on another
// job would otherwise report the first job's outcome for the second.
func TestReplayRejectsAcrossJobActions(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	one := f.ownerSay(t, "first", mentionTo(f.builder, "do it")).Jobs[0].ID
	two := f.ownerSay(t, "second", mentionTo(f.reviewer, "review it")).Jobs[0].ID

	if _, _, err := f.s.CancelJob(ctx, one, "cancel-key"); err != nil {
		t.Fatalf("CancelJob: %v", err)
	}
	if _, _, err := f.s.CancelJob(ctx, two, "cancel-key"); !errors.Is(err, ErrKeyReused) {
		t.Fatalf("err = %v, want ErrKeyReused when a key is reused for another job", err)
	}
	// The second job must be untouched by the refusal.
	got, err := f.s.Job(ctx, two)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != model.JobQueued {
		t.Fatalf("job state = %s, want it left queued", got.State)
	}
}

// TestRequestDigestIsRecordedAndStable pins the two properties the comparison
// rests on: a digest is written for every keyed operation, and equal requests
// produce equal digests. A digest that varied per call would make every retry
// look like a reuse.
func TestRequestDigestIsRecordedAndStable(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)

	if _, _, err := s.CreateChannel(ctx, CreateChannelRequest{
		Name: "project-a", Root: "/p/project-a", Key: "k1",
	}); err != nil {
		t.Fatalf("CreateChannel: %v", err)
	}

	var digest string
	if err := s.db.QueryRowContext(ctx,
		`SELECT request_digest FROM idempotency_keys WHERE operation = 'channel.create' AND key = 'k1'`,
	).Scan(&digest); err != nil {
		t.Fatalf("read digest: %v", err)
	}
	if len(digest) != 64 {
		t.Fatalf("digest = %q, want 64 hex characters", digest)
	}

	req := CreateChannelRequest{Name: "project-a", Root: "/p/project-a", Key: "k1"}
	a, err := requestDigest(req)
	if err != nil {
		t.Fatal(err)
	}
	b, err := requestDigest(req)
	if err != nil {
		t.Fatal(err)
	}
	if a != b {
		t.Fatal("the same request produced two digests")
	}
	if a != digest {
		t.Fatalf("recorded digest %q does not match the request's own %q", digest, a)
	}
}

// TestLegacyReplayRecordHasNoDigestToCompare covers the upgrade case. Rows
// written before migration 2 carry an empty digest, meaning "unknown" rather
// than "digest of an empty request", and must replay rather than be refused:
// breaking an in-flight client retry at upgrade time would be a certain harm
// inflicted to prevent a possible one.
func TestLegacyReplayRecordHasNoDigestToCompare(t *testing.T) {
	ctx := context.Background()
	s := testStore(t)

	ch, _, err := s.CreateChannel(ctx, CreateChannelRequest{Name: "project-a", Root: "/p/project-a"})
	if err != nil {
		t.Fatalf("CreateChannel: %v", err)
	}
	// Rewrite the record the way migration 1 would have left it.
	encoded := `{"ID":"` + ch.ID.String() + `"}`
	if _, err := s.db.ExecContext(ctx,
		`INSERT INTO idempotency_keys (operation, key, result_json, request_digest, created_at)
		 VALUES ('channel.lifecycle', 'legacy', ?, '', 't')`, encoded); err != nil {
		t.Fatalf("seed legacy row: %v", err)
	}

	// Any request under that key replays, because there is no recorded digest
	// to disagree with.
	out, replayed, err := s.SetChannelLifecycle(ctx, ch.ID, model.ChannelPaused, "legacy")
	if err != nil {
		t.Fatalf("legacy replay: %v", err)
	}
	if !replayed {
		t.Fatal("a legacy record did not replay")
	}
	if out.ID != ch.ID {
		t.Fatalf("replay returned %s, want %s", out.ID, ch.ID)
	}
	// And it really did replay: the channel was not paused.
	live, err := s.Channel(ctx, ch.ID)
	if err != nil {
		t.Fatal(err)
	}
	if live.Lifecycle != model.ChannelActive {
		t.Fatalf("lifecycle = %s; the legacy replay performed work", live.Lifecycle)
	}
}

// TestMigrationTwoUpgradesAPopulatedV1Database exercises the real embedded
// migration 2 over a database that already holds v1 rows — the case that now
// exists on developer machines, and the reason migration 1 is frozen. The
// earlier upgrade tests use a synthetic step; this one
// proves the shipped migration applies, backs up, and leaves old rows readable.
func TestMigrationTwoUpgradesAPopulatedV1Database(t *testing.T) {
	ctx := context.Background()
	ms := mustLoad(t)
	if len(ms) < 2 {
		t.Skip("no second migration to test")
	}

	dbPath := filepath.Join(t.TempDir(), "veil.db")
	db, err := sql.Open(driverName, dsn(Options{Path: dbPath}))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	// Stop at migration 1: a genuine pre-upgrade database, not a fresh one
	// stamped with an old version.
	if _, err := migrateSet(ctx, db, dbPath, ms[:1]); err != nil {
		t.Fatalf("migrate to v1: %v", err)
	}
	if _, err := db.ExecContext(ctx,
		`INSERT INTO idempotency_keys (operation, key, result_json, created_at)
		 VALUES ('channel.create', 'pre-upgrade', '{"ID":"x"}', 't')`); err != nil {
		t.Fatalf("seed v1 row: %v", err)
	}

	backup, err := migrateSet(ctx, db, dbPath, ms)
	if err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	if backup == "" {
		t.Fatal("upgrading a populated database made no backup")
	}
	if v, err := userVersion(ctx, db); err != nil || v != len(ms) {
		t.Fatalf("user_version = %d (%v), want %d", v, err, len(ms))
	}

	// The pre-upgrade row survived and reads as "digest unknown".
	var digest, result string
	if err := db.QueryRowContext(ctx,
		`SELECT request_digest, result_json FROM idempotency_keys WHERE key = 'pre-upgrade'`,
	).Scan(&digest, &result); err != nil {
		t.Fatalf("read upgraded row: %v", err)
	}
	if digest != "" {
		t.Fatalf("pre-upgrade digest = %q, want empty", digest)
	}
	if result != `{"ID":"x"}` {
		t.Fatalf("the upgrade altered a recorded result: %q", result)
	}

	// The new column refuses a value that is neither absent nor a full digest,
	// so a truncated write fails rather than silently never matching.
	if _, err := db.ExecContext(ctx,
		`INSERT INTO idempotency_keys (operation, key, result_json, request_digest, created_at)
		 VALUES ('channel.create', 'short', '{}', 'abc', 't')`); err == nil {
		t.Fatal("a malformed request digest was accepted")
	}
}

// Every value handed to idempotent as a request must be fully visible to
// encoding/json: an unexported field is silently skipped, so two requests that
// differ only there would share a digest and the second would replay the first.
// A time.Time would go the other way and make every retry look like a reuse.
func TestRequestTypesAreFullyDigestible(t *testing.T) {
	types := []any{
		CreateChannelRequest{}, CreateBindingRequest{}, ConfigRevisionFields{},
		StartAttemptRequest{}, CompleteAttemptRequest{}, AttemptResultMessage{},
		AppendMessageRequest{}, MentionRequest{}, jobActionRequest{},
		RejectionRequest{}, FindingRequest{},
	}
	seen := map[reflect.Type]bool{}
	var walk func(t *testing.T, rt reflect.Type, path string)
	walk = func(t *testing.T, rt reflect.Type, path string) {
		for rt.Kind() == reflect.Ptr || rt.Kind() == reflect.Slice ||
			rt.Kind() == reflect.Array || rt.Kind() == reflect.Map {
			rt = rt.Elem()
		}
		if rt.Kind() != reflect.Struct || seen[rt] {
			return
		}
		seen[rt] = true
		if rt == reflect.TypeOf(time.Time{}) {
			t.Errorf("%s is a time.Time: every request would digest differently", path)
			return
		}
		for i := 0; i < rt.NumField(); i++ {
			f := rt.Field(i)
			if !f.IsExported() {
				t.Errorf("%s.%s is unexported: json.Marshal skips it, so it cannot affect the digest", path, f.Name)
				continue
			}
			switch f.Type.Kind() {
			case reflect.Func, reflect.Chan, reflect.UnsafePointer:
				t.Errorf("%s.%s is a %s: json.Marshal fails, so the operation would error", path, f.Name, f.Type.Kind())
			}
			walk(t, f.Type, path+"."+f.Name)
		}
	}
	for _, v := range types {
		rt := reflect.TypeOf(v)
		walk(t, rt, rt.Name())
	}
}

// The digest must actually distinguish requests that differ in a nested field.
func TestDigestSeesNestedDifferences(t *testing.T) {
	a, err := requestDigest(CreateBindingRequest{Config: ConfigRevisionFields{Model: "opus"}})
	if err != nil {
		t.Fatal(err)
	}
	b, err := requestDigest(CreateBindingRequest{Config: ConfigRevisionFields{Model: "sonnet"}})
	if err != nil {
		t.Fatal(err)
	}
	if a == b {
		t.Fatal("a nested field change did not change the digest")
	}
	c, err := requestDigest(AppendMessageRequest{
		Mentions: []MentionRequest{{TargetRole: "builder", Task: "one"}}})
	if err != nil {
		t.Fatal(err)
	}
	d, err := requestDigest(AppendMessageRequest{
		Mentions: []MentionRequest{{TargetRole: "builder", Task: "two"}}})
	if err != nil {
		t.Fatal(err)
	}
	if c == d {
		t.Fatal("a mention task change did not change the digest")
	}
}

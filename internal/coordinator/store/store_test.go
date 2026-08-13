package store

import (
	"context"
	"database/sql"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

func testStore(t *testing.T) *Store {
	t.Helper()
	dir := t.TempDir()
	s, err := OpenWith(context.Background(), Options{Path: filepath.Join(dir, "veil.db")})
	if err != nil {
		t.Fatalf("OpenWith: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestOpenCreatesCurrentSchema(t *testing.T) {
	s := testStore(t)

	want, err := SchemaVersion()
	if err != nil {
		t.Fatalf("SchemaVersion: %v", err)
	}
	got, err := userVersion(context.Background(), s.db)
	if err != nil {
		t.Fatalf("userVersion: %v", err)
	}
	if got != want {
		t.Fatalf("user_version = %d, want %d", got, want)
	}
	if s.BackupPath() != "" {
		t.Errorf("a fresh database should need no backup, got %q", s.BackupPath())
	}
}

// TestOpenVerifiesEffectivePragmas is the check that keeps every referential
// invariant in the schema real. If foreign_keys silently failed to apply, the
// DDL would still load and every FK would quietly stop being enforced.
func TestOpenEffectivePragmas(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()

	checks := []struct{ pragma, want string }{
		{"foreign_keys", "1"},
		{"journal_mode", "wal"},
		{"busy_timeout", "5000"},
		{"secure_delete", "1"},
		{"synchronous", "2"},
	}
	for _, c := range checks {
		var got string
		if err := s.db.QueryRowContext(ctx, "PRAGMA "+c.pragma).Scan(&got); err != nil {
			t.Fatalf("PRAGMA %s: %v", c.pragma, err)
		}
		if !strings.EqualFold(got, c.want) {
			t.Errorf("PRAGMA %s = %q, want %q", c.pragma, got, c.want)
		}
	}
}

// TestOpenCreatesPrivateFiles covers the database permission requirement of
// the plan Tests. The -wal and -shm sidecars hold committed page data
// and are exactly as sensitive as the main file.
func TestOpenCreatesPrivateFiles(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "veil.db")
	s, err := OpenWith(context.Background(), Options{Path: dbPath})
	if err != nil {
		t.Fatalf("OpenWith: %v", err)
	}
	defer s.Close()

	// Force the WAL sidecars into existence.
	if _, err := s.db.Exec(`INSERT INTO counters(name,value) VALUES('probe',1)`); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := s.securePrivateFiles(); err != nil {
		t.Fatalf("securePrivateFiles: %v", err)
	}

	for _, suffix := range []string{"", "-wal", "-shm"} {
		p := dbPath + suffix
		info, err := os.Lstat(p)
		if err != nil {
			continue // sidecar may be absent depending on checkpoint timing
		}
		if got := info.Mode().Perm(); got != 0o600 {
			t.Errorf("%s mode = %#o, want 0600", filepath.Base(p), got)
		}
	}
	// The containing directory must be private too.
	info, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o700 {
		t.Errorf("state dir mode = %#o, want 0700", got)
	}
}

// TestOpenHandlesURIMetacharactersInPath covers the DSN escaping. The driver
// hands the whole DSN to sqlite3_open_v2 with SQLITE_OPEN_URI, so '?', '#',
// and '%' are URI syntax there while remaining ordinary bytes in a Unix path.
// Concatenating the path would make Veil open a file other than the one whose
// permissions it verified and reports — or refuse a perfectly valid XDG path.
func TestOpenHandlesURIMetacharactersInPath(t *testing.T) {
	ctx := context.Background()

	dirs := []struct{ name, dir string }{
		{"question mark", "state?x=1"},
		{"hash", "state#frag"},
		{"percent", "state%2Fesc"},
		{"space", "veil state"},
		{"ampersand", "a&b"},
		{"unicode", "状態"},
	}
	for _, tc := range dirs {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), tc.dir)
			if err := os.Mkdir(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			dbPath := filepath.Join(dir, "veil.db")

			s, err := OpenWith(ctx, Options{Path: dbPath})
			if err != nil {
				t.Fatalf("OpenWith(%q): %v", dbPath, err)
			}
			defer s.Close()

			// SQLite must have opened exactly the path Veil verified, not a
			// prefix of it and not one with an escape decoded away.
			var opened string
			if err := s.db.QueryRowContext(ctx, `SELECT file FROM pragma_database_list WHERE name='main'`).
				Scan(&opened); err != nil {
				t.Fatal(err)
			}
			if opened != dbPath {
				t.Fatalf("SQLite opened %q, want %q", opened, dbPath)
			}

			// The database is usable and its files are private where Veil says.
			if _, err := s.db.ExecContext(ctx,
				`INSERT INTO counters(name,value) VALUES('probe',1)`); err != nil {
				t.Fatalf("write: %v", err)
			}
			if err := s.securePrivateFiles(); err != nil {
				t.Fatalf("securePrivateFiles: %v", err)
			}
			for _, suffix := range []string{"", "-wal"} {
				info, err := os.Lstat(dbPath + suffix)
				if err != nil {
					t.Fatalf("stat %s: %v", dbPath+suffix, err)
				}
				if got := info.Mode().Perm(); got != 0o600 {
					t.Errorf("%s mode = %#o, want 0600", filepath.Base(dbPath+suffix), got)
				}
			}
		})
	}
}

// TestSecurePrivateFilesRequiresTheDatabase is the other half of the same
// concern: if the main database is not where Veil thinks it is, tightening
// must fail loudly rather than silently succeed over nothing.
func TestSecurePrivateFilesRequiresTheDatabase(t *testing.T) {
	s := &Store{path: filepath.Join(t.TempDir(), "absent.db")}
	if err := s.securePrivateFiles(); err == nil {
		t.Fatal("securePrivateFiles accepted a missing database file")
	}
}

// TestReadOnlyOpenIsObservationalButNotIncurious covers both halves of the
// read-only contract: it must not create or chmod anything, and it must still
// refuse a database that is not private. The weakest entry point into the
// store should not be the one that checks least.
func TestReadOnlyOpenIsObservationalButNotIncurious(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "veil.db")

	s, err := OpenWith(ctx, Options{Path: dbPath})
	if err != nil {
		t.Fatalf("OpenWith: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	ro, err := OpenWith(ctx, Options{Path: dbPath, ReadOnly: true})
	if err != nil {
		t.Fatalf("read-only open of a private database: %v", err)
	}
	ro.Close()

	// A world-readable database must be refused, not silently read.
	if err := os.Chmod(dbPath, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenWith(ctx, Options{Path: dbPath, ReadOnly: true}); err == nil {
		t.Fatal("read-only open accepted a world-readable database")
	}
	// And refusing it must not have tightened it — that would be a mutation.
	info, err := os.Lstat(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o644 {
		t.Fatalf("a read-only open changed the file mode to %#o; it must be observational", got)
	}

	// A read-only open must not create a missing directory either.
	absent := filepath.Join(dir, "missing", "veil.db")
	if _, err := OpenWith(ctx, Options{Path: absent, ReadOnly: true}); err == nil {
		t.Fatal("read-only open accepted a missing state directory")
	}
	if _, err := os.Lstat(filepath.Dir(absent)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatal("a read-only open created the state directory")
	}
}

func TestOpenIsIdempotent(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "veil.db")
	ctx := context.Background()

	first, err := OpenWith(ctx, Options{Path: dbPath})
	if err != nil {
		t.Fatalf("first open: %v", err)
	}
	if _, err := first.db.Exec(
		`INSERT INTO counters(name,value) VALUES('kept',7)`); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	second, err := OpenWith(ctx, Options{Path: dbPath})
	if err != nil {
		t.Fatalf("second open: %v", err)
	}
	defer second.Close()

	if second.BackupPath() != "" {
		t.Errorf("reopening an up-to-date database made a backup: %q", second.BackupPath())
	}
	var v int
	if err := second.db.QueryRow(`SELECT value FROM counters WHERE name='kept'`).Scan(&v); err != nil {
		t.Fatalf("read back: %v", err)
	}
	if v != 7 {
		t.Fatalf("value = %d, want 7 (data did not survive reopen)", v)
	}
}

func TestLoadMigrationsAreContiguous(t *testing.T) {
	ms, err := loadMigrations()
	if err != nil {
		t.Fatalf("loadMigrations: %v", err)
	}
	if len(ms) == 0 {
		t.Fatal("no migrations embedded")
	}
	for i, m := range ms {
		if m.version != i+1 {
			t.Fatalf("migration %d has version %d, want %d", i, m.version, i+1)
		}
		if strings.TrimSpace(m.sql) == "" {
			t.Fatalf("migration %d (%s) is empty", m.version, m.name)
		}
	}
}

// --- Upgrade, backup, and refusal paths --------------------------------

// currentVersion is the newest embedded migration, and the version a freshly
// opened database sits at. The upgrade tests below are written against it
// rather than against a literal, so adding a real migration does not silently
// turn them into no-ops: migrateSet returns immediately when current == target,
// which would let a test that hard-coded 1 and 2 "pass" without upgrading
// anything.
func currentVersion(t *testing.T) int {
	t.Helper()
	v, err := SchemaVersion()
	if err != nil {
		t.Fatalf("SchemaVersion: %v", err)
	}
	return v
}

// addendumMigration is a synthetic follow-on migration used to exercise the
// upgrade and backup paths with a step whose failure modes the test controls.
func addendumMigration(t *testing.T) migration {
	t.Helper()
	return migration{
		version: currentVersion(t) + 1,
		name:    "test_addendum",
		sql:     `CREATE TABLE test_addendum (id TEXT PRIMARY KEY) STRICT;`,
	}
}

// brokenMigration is a step that fails to parse, numbered to follow after.
func brokenMigration(t *testing.T, offset int, table string) migration {
	t.Helper()
	return migration{
		version: currentVersion(t) + offset,
		name:    "broken",
		sql:     `CREATE TABLE ` + table + ` (this is not sql);`,
	}
}

func openAtCurrent(t *testing.T) (*Store, string) {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "veil.db")
	s, err := OpenWith(context.Background(), Options{Path: dbPath})
	if err != nil {
		t.Fatalf("OpenWith: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s, dbPath
}

// TestMigrateBacksUpBeforeUpgrading covers the plan: a migration
// that starts from a populated database backs it up first, and the backup is
// independently openable at the pre-migration schema version.
func TestMigrateBacksUpBeforeUpgrading(t *testing.T) {
	ctx := context.Background()
	s, dbPath := openAtCurrent(t)

	if _, err := s.db.Exec(
		`INSERT INTO channels (id,name,root,dispatch_mode,lifecycle,
		   max_handoff_depth,max_jobs_per_chain,max_queued_per_binding,
		   max_message_bytes,max_context_bytes,next_seq,created_at,updated_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0685','project-a','/p/project-a',
		         'manual','active',8,16,100,65536,131072,1,'t','t')`); err != nil {
		t.Fatalf("seed: %v", err)
	}

	base := currentVersion(t)
	ms := append(mustLoad(t), addendumMigration(t))
	backup, err := migrateSet(ctx, s.db, dbPath, ms)
	if err != nil {
		t.Fatalf("migrateSet: %v", err)
	}
	if backup == "" {
		t.Fatal("upgrading a populated database made no backup")
	}

	// The upgrade landed.
	if v, err := userVersion(ctx, s.db); err != nil || v != base+1 {
		t.Fatalf("user_version = %d (%v), want %d", v, err, base+1)
	}
	if _, err := s.db.Exec(`INSERT INTO test_addendum(id) VALUES('x')`); err != nil {
		t.Fatalf("the pending migration did not apply: %v", err)
	}

	// The backup is a real, readable database at the pre-migration version
	// and still holds the seeded row.
	info, err := os.Lstat(backup)
	if err != nil {
		t.Fatalf("backup missing: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Errorf("backup mode = %#o, want 0600", got)
	}
	bdb, err := sql.Open(driverName, "file:"+backup+"?mode=ro")
	if err != nil {
		t.Fatalf("open backup: %v", err)
	}
	defer bdb.Close()
	var v int
	if err := bdb.QueryRow("PRAGMA user_version").Scan(&v); err != nil || v != base {
		t.Fatalf("backup user_version = %d (%v), want %d", v, err, base)
	}
	var name string
	if err := bdb.QueryRow(`SELECT name FROM channels`).Scan(&name); err != nil {
		t.Fatalf("backup lost its data: %v", err)
	}
	if name != "project-a" {
		t.Fatalf("backup channel = %q, want project-a", name)
	}
	// The backup must predate the upgrade.
	if _, err := bdb.Exec(`SELECT 1 FROM test_addendum`); err == nil {
		t.Error("backup contains the post-migration table; it was taken too late")
	}
}

// TestFailedMigrationLeavesUsableBackupAndOriginal covers the other half of
// step 6: when a migration fails, the original database keeps its old schema
// version and the backup remains usable.
func TestFailedMigrationLeavesUsableBackupAndOriginal(t *testing.T) {
	ctx := context.Background()
	s, dbPath := openAtCurrent(t)

	if _, err := s.db.Exec(
		`INSERT INTO counters(name,value) VALUES('precious',42)`); err != nil {
		t.Fatalf("seed: %v", err)
	}

	base := currentVersion(t)
	broken := brokenMigration(t, 1, "oops")
	backup, err := migrateSet(ctx, s.db, dbPath, append(mustLoad(t), broken))
	if err == nil {
		t.Fatal("a broken migration was accepted")
	}
	if !errors.Is(err, ErrMigration) {
		t.Fatalf("error = %v, want ErrMigration", err)
	}
	if backup == "" {
		t.Fatal("no backup was reported for a failed migration")
	}
	if _, err := os.Lstat(backup); err != nil {
		t.Fatalf("backup missing after a failed migration: %v", err)
	}

	// The original must still be at its starting version with its data intact —
	// a half-migrated database is worse than an un-migrated one.
	if v, err := userVersion(ctx, s.db); err != nil || v != base {
		t.Fatalf("original user_version = %d (%v), want %d", v, err, base)
	}
	var v int
	if err := s.db.QueryRow(`SELECT value FROM counters WHERE name='precious'`).Scan(&v); err != nil {
		t.Fatalf("original lost data: %v", err)
	}
	if v != 42 {
		t.Fatalf("original value = %d, want 42", v)
	}
	// And no partial artifact from the failed step survived.
	if _, err := s.db.Exec(`SELECT 1 FROM oops`); err == nil {
		t.Error("the failed migration left a partial table behind")
	}
}

// TestFailedLaterMigrationLeavesOriginalVersion covers the multi-step case the
// single-pending-migration test cannot reach: migration 2 succeeds and 3
// fails. A per-migration commit boundary would leave the live database at 2 —
// a version no release ever shipped and nothing will roll back — so the whole
// pending set must share one boundary.
func TestFailedLaterMigrationLeavesOriginalVersion(t *testing.T) {
	ctx := context.Background()
	s, dbPath := openAtCurrent(t)

	if _, err := s.db.Exec(
		`INSERT INTO counters(name,value) VALUES('precious',42)`); err != nil {
		t.Fatalf("seed: %v", err)
	}

	base := currentVersion(t)
	third := brokenMigration(t, 2, "nope")
	ms := append(mustLoad(t), addendumMigration(t), third)

	backup, err := migrateSet(ctx, s.db, dbPath, ms)
	if err == nil {
		t.Fatal("a broken third migration was accepted")
	}
	if !errors.Is(err, ErrMigration) {
		t.Fatalf("error = %v, want ErrMigration", err)
	}
	if backup == "" {
		t.Fatal("no backup was reported")
	}

	// Logically at the starting version, with no artifact from the migration
	// that did succeed before the failure.
	if v, verr := userVersion(ctx, s.db); verr != nil || v != base {
		t.Fatalf("user_version = %d (%v), want %d", v, verr, base)
	}
	if _, err := s.db.Exec(`SELECT 1 FROM test_addendum`); err == nil {
		t.Error("the penultimate migration's table survived a failure in the last one")
	}
	if _, err := s.db.Exec(`SELECT 1 FROM nope`); err == nil {
		t.Error("the failed migration left a partial table behind")
	}
	var v int
	if err := s.db.QueryRow(`SELECT value FROM counters WHERE name='precious'`).Scan(&v); err != nil {
		t.Fatalf("original lost data: %v", err)
	}
	if v != 42 {
		t.Fatalf("original value = %d, want 42", v)
	}

	// Removing the broken step must let the same database upgrade cleanly,
	// proving the rollback left it usable rather than merely unchanged.
	if _, err := migrateSet(ctx, s.db, dbPath, append(mustLoad(t), addendumMigration(t))); err != nil {
		t.Fatalf("retrying without the broken step failed: %v", err)
	}
	if v, verr := userVersion(ctx, s.db); verr != nil || v != base+1 {
		t.Fatalf("user_version = %d (%v) after a clean retry, want %d", v, verr, base+1)
	}
}

// TestVerifySchemaRunsInsideTheMigrationTransaction proves the verification is
// wired to the transaction rather than to the database handle. Running it
// after the commit would turn "this upgrade is wrong" into a report about a
// database that has already changed; running it inside is what lets the
// upgrade abort. Its own failure branches are asserted here because a
// migration that stamps the wrong version cannot reach them — applyPending
// stamps every step itself.
func TestVerifySchemaRunsInsideTheMigrationTransaction(t *testing.T) {
	ctx := context.Background()
	s, _ := openAtCurrent(t)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()

	// Uncommitted work must be visible to the verifier, or it would be
	// checking the pre-migration database.
	if _, err := tx.ExecContext(ctx, `PRAGMA user_version = 7`); err != nil {
		t.Fatal(err)
	}
	if err := verifySchema(ctx, tx, 7); err != nil {
		t.Fatalf("verifySchema did not see the transaction's own change: %v", err)
	}
	if err := verifySchema(ctx, tx, 8); err == nil {
		t.Fatal("verifySchema accepted a version it was not asked for")
	}
}

// TestMigrateRefusesDowngrade covers the case where an older binary opens a
// database written by a newer one. Running old migrations over a newer schema
// would corrupt tables the old binary knows nothing about.
func TestMigrateRefusesDowngrade(t *testing.T) {
	ctx := context.Background()
	s, dbPath := openAtCurrent(t)

	if _, err := s.db.Exec(`PRAGMA user_version = 99`); err != nil {
		t.Fatalf("stamp future version: %v", err)
	}
	_, err := migrateSet(ctx, s.db, dbPath, mustLoad(t))
	if err == nil {
		t.Fatal("a newer database was silently downgraded")
	}
	if !strings.Contains(err.Error(), "newer than this binary supports") {
		t.Errorf("error = %v, want an actionable upgrade message", err)
	}
	// Nothing was changed.
	if v, _ := userVersion(ctx, s.db); v != 99 {
		t.Errorf("user_version = %d, want it left at 99", v)
	}
}

func TestOpenSkipMigrateRefusesStaleSchema(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "veil.db")

	// A database that has never been migrated.
	empty, err := sql.Open(driverName, "file:"+dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := empty.Exec(`CREATE TABLE placeholder(x TEXT)`); err != nil {
		t.Fatal(err)
	}
	empty.Close()

	if _, err := OpenWith(ctx, Options{Path: dbPath, SkipMigrate: true}); err == nil {
		t.Fatal("SkipMigrate accepted a database at the wrong schema version")
	}
}

func TestValidateMigrationSequence(t *testing.T) {
	m := func(v int) migration { return migration{version: v, name: "m", sql: "SELECT 1;"} }

	tests := []struct {
		name string
		ms   []migration
		ok   bool
	}{
		{"single", []migration{m(1)}, true},
		{"contiguous", []migration{m(1), m(2), m(3)}, true},

		{"empty", nil, false},
		// A gap lets a database stamped version 3 look fully migrated even
		// though version 2's tables were never created.
		{"gap", []migration{m(1), m(3)}, false},
		{"duplicate", []migration{m(1), m(1)}, false},
		{"does not start at 1", []migration{m(2), m(3)}, false},
		{"zero version", []migration{m(0)}, false},
		{"negative version", []migration{m(-1)}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateMigrationSequence(tc.ms)
			if tc.ok && err != nil {
				t.Fatalf("validateMigrationSequence = %v, want accepted", err)
			}
			if !tc.ok && err == nil {
				t.Fatal("validateMigrationSequence accepted an invalid set")
			}
		})
	}
}

// TestEmbeddedMigrationsAreValid runs the same gate over what actually ships.
func TestEmbeddedMigrationsAreValid(t *testing.T) {
	if err := validateMigrationSequence(mustLoad(t)); err != nil {
		t.Fatalf("embedded migration set is invalid: %v", err)
	}
}

func mustLoad(t *testing.T) []migration {
	t.Helper()
	ms, err := loadMigrations()
	if err != nil {
		t.Fatalf("loadMigrations: %v", err)
	}
	return ms
}

// claimNext preserves the earlier (job, claimed, error) shape of ClaimNextJob.
//
// The tests that use it are about ordering, racing, and the one-active-job
// invariant; none of them asks why a claim was withheld. Keeping their call
// shape means the scheduler's added defer reporting did not force edits to assertions it
// does not change, so a diff in those tests still means a behaviour change.
// TestClaimDeferReasons covers the new field directly.
func claimNext(ctx context.Context, s *Store, bindingID model.ID) (model.Job, bool, error) {
	c, err := s.ClaimNextJob(ctx, bindingID)
	return c.Job, c.Claimed, err
}

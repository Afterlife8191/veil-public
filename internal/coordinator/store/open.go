// Package store owns Veil v2's SQLite persistence: schema migrations,
// connection configuration, and the transactional operations that preserve
// the coordinator's invariants.
//
// Nothing above this package writes SQLite directly, and
// no caller updates lifecycle state with ad hoc SQL (rule 6). Every operation
// that must be atomic is one transaction here.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Afterlife8191/veil-public/internal/coordinator/paths"

	_ "modernc.org/sqlite" // CGo-free SQLite driver, pinned in go.mod
)

// driverName is the database/sql driver registered by modernc.org/sqlite.
const driverName = "sqlite"

// ErrStore reports a failure opening or configuring the database.
var ErrStore = errors.New("store")

// Connection defaults.
const (
	// busyTimeout bounds how long a writer waits for a competing writer
	// before returning SQLITE_BUSY. WAL allows concurrent readers but still
	// serializes writers, so a bounded wait converts most contention into a
	// short block instead of a spurious error. It is bounded rather than
	// infinite so a wedged writer surfaces as an error instead of hanging
	// the coordinator forever.
	busyTimeout = 5 * time.Second

	// maxOpenConns is 1 on purpose.
	//
	// SQLite serializes writers regardless, and the coordinator's throughput
	// is bounded by provider turns measured in seconds, not by database
	// concurrency. A single connection removes an entire class of failure:
	// no SQLITE_BUSY between our own goroutines, no risk of a transaction
	// being split across connections, and deterministic ordering in the
	// concurrency tests. If read throughput ever matters, the right change
	// is a separate read-only pool, not loosening this.
	maxOpenConns = 1

	maxIdleConns    = 1
	connMaxLifetime = 0 // reuse the connection for the process lifetime
)

// Options configure a store.
type Options struct {
	// Path is the database file path. Required.
	Path string
	// ReadOnly opens the database without allowing writes or migrations.
	ReadOnly bool
	// SkipMigrate opens without running migrations and fails if the schema
	// version does not already match. Used by tooling that must not alter
	// the database.
	SkipMigrate bool
	// Now overrides the clock, for tests.
	Now func() time.Time
}

// Store is the coordinator's SQLite persistence layer.
type Store struct {
	db   *sql.DB
	path string
	now  func() time.Time

	// backupPath records the pre-migration backup written during Open, if
	// any, so the caller can report it.
	backupPath string
}

// Open resolves the default XDG database path, ensures the state directory,
// and opens the store, migrating it to the current schema.
func Open(ctx context.Context) (*Store, error) {
	p, err := paths.Resolve()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrStore, err)
	}
	if err := p.EnsureStateDir(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrStore, err)
	}
	return OpenWith(ctx, Options{Path: p.DB})
}

// OpenWith opens the store described by opts.
func OpenWith(ctx context.Context, opts Options) (*Store, error) {
	if opts.Path == "" {
		return nil, fmt.Errorf("%w: database path is required", ErrStore)
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}

	// The containing directory must exist and be private before a database
	// file is created inside it. Creating the file first would briefly place
	// private state in a directory nobody has checked.
	//
	// A read-only open is observational and must not mutate the filesystem:
	// tooling that inspects a database has no business creating or chmod-ing
	// the directory holding it. It still verifies the directory it found.
	dir := filepath.Dir(opts.Path)
	if opts.ReadOnly {
		if err := paths.VerifyDir(dir); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrStore, err)
		}
		// Observational does not mean incurious. A read-only open cannot
		// tighten the database, but it must still refuse to read one that is
		// a symlink, not a regular file, not ours, or readable by others —
		// otherwise the weakest entry point into the store is the one that
		// checks least.
		if err := paths.VerifyPrivateFile(opts.Path); err != nil {
			return nil, fmt.Errorf("%w: %w", ErrStore, err)
		}
	} else if err := paths.EnsureDir(dir); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrStore, err)
	}

	db, err := sql.Open(driverName, dsn(opts))
	if err != nil {
		return nil, fmt.Errorf("%w: open %s: %w", ErrStore, opts.Path, err)
	}
	db.SetMaxOpenConns(maxOpenConns)
	db.SetMaxIdleConns(maxIdleConns)
	db.SetConnMaxLifetime(connMaxLifetime)

	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("%w: connect to %s: %w", ErrStore, opts.Path, err)
	}

	s := &Store{db: db, path: opts.Path, now: opts.Now}

	// Verify the PRAGMAs actually took effect rather than trusting the DSN.
	// A driver that silently ignored an unknown pragma name would otherwise
	// leave foreign keys off, and every referential invariant in the schema
	// would quietly stop being enforced.
	if err := s.verifyPragmas(ctx, opts.ReadOnly); err != nil {
		db.Close()
		return nil, err
	}

	if !opts.ReadOnly && !opts.SkipMigrate {
		backup, err := migrate(ctx, db, opts.Path)
		if err != nil {
			db.Close()
			return nil, err
		}
		s.backupPath = backup
	} else if err := s.requireCurrentSchema(ctx); err != nil {
		db.Close()
		return nil, err
	}

	// SQLite creates the database and its -wal/-shm sidecars honoring the
	// process umask, so bring them to 0600 rather than assuming the umask
	// was strict. The sidecars carry committed page data and are exactly as
	// sensitive as the main file.
	if !opts.ReadOnly {
		if err := s.securePrivateFiles(); err != nil {
			db.Close()
			return nil, err
		}
	}

	return s, nil
}

// fileURI renders a filesystem path as a SQLite file: URI with the given query.
//
// The path must be percent-escaped rather than concatenated. The driver hands
// the whole DSN to sqlite3_open_v2 with SQLITE_OPEN_URI, so SQLite parses it
// as a URI: an unescaped '?' would truncate the path and turn the remainder
// into query parameters, '#' would start a fragment, and '%' would introduce a
// percent-escape SQLite decodes. All three are legal bytes in a Unix path, so
// an XDG path containing one would make Veil open a different file from the
// one it verified permissions on — or refuse a valid path outright.
//
// OmitHost keeps the "file:/abs/path" form (a valid SQLite URI with no
// authority) instead of "file://abs" where the first path segment would be
// read as a hostname.
func fileURI(path, query string) string {
	u := url.URL{Scheme: "file", OmitHost: true, Path: path, RawQuery: query}
	return u.String()
}

// dsn builds the driver connection string.
//
// PRAGMAs are set through the DSN so they apply to every connection the pool
// opens. Setting them with a one-off Exec would configure only whichever
// connection happened to serve that call.
func dsn(opts Options) string {
	pragmas := []string{
		"foreign_keys(1)",
		fmt.Sprintf("busy_timeout(%d)", busyTimeout.Milliseconds()),
		// secure_delete overwrites deleted content with zeroes inside the
		// database file. Its limits are documented in the design; it
		// is not a claim of physical erasure.
		"secure_delete(1)",
	}
	if !opts.ReadOnly {
		// WAL is a persistent property of the database file, so it is only
		// requested on a writable open.
		pragmas = append(pragmas, "journal_mode(WAL)")
		// Full synchronous is the safe pairing with WAL for a database that
		// records irreversible provider side effects: NORMAL can lose the
		// last commits on a power failure, and a lost "job started" record
		// is exactly the ambiguity the design refuses to resolve by replaying.
		pragmas = append(pragmas, "synchronous(FULL)")
	}

	q := url.Values{}
	for _, p := range pragmas {
		q.Add("_pragma", p)
	}
	if opts.ReadOnly {
		q.Set("mode", "ro")
	}
	return fileURI(opts.Path, q.Encode())
}

// verifyPragmas reads back the settings that carry a correctness guarantee.
func (s *Store) verifyPragmas(ctx context.Context, readOnly bool) error {
	type check struct {
		pragma string
		want   string
		why    string
	}
	checks := []check{
		{"foreign_keys", "1", "referential invariants in the schema depend on it"},
		{"busy_timeout", fmt.Sprint(busyTimeout.Milliseconds()), "writer contention must block briefly, not fail immediately"},
	}
	if !readOnly {
		checks = append(checks,
			check{"journal_mode", "wal", "concurrent readers and crash recovery depend on it"},
			check{"synchronous", "2", "a lost commit would create an unresolvable delivery ambiguity"},
		)
	}

	for _, c := range checks {
		var got string
		if err := s.db.QueryRowContext(ctx, "PRAGMA "+c.pragma).Scan(&got); err != nil {
			return fmt.Errorf("%w: read PRAGMA %s: %w", ErrStore, c.pragma, err)
		}
		if !strings.EqualFold(got, c.want) {
			return fmt.Errorf("%w: PRAGMA %s is %q, want %q (%s)", ErrStore, c.pragma, got, c.want, c.why)
		}
	}
	return nil
}

// requireCurrentSchema fails unless the database already matches this
// binary's schema version.
func (s *Store) requireCurrentSchema(ctx context.Context) error {
	want, err := SchemaVersion()
	if err != nil {
		return err
	}
	got, err := userVersion(ctx, s.db)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrStore, err)
	}
	if got != want {
		return fmt.Errorf("%w: database schema version is %d, want %d and migration is disabled",
			ErrStore, got, want)
	}
	return nil
}

// securePrivateFiles tightens the database and its WAL sidecars to 0600.
//
// The main database file must exist by now: a successful writable open created
// it. Treating a missing one as "nothing to tighten" would silently accept the
// case that matters most — SQLite having opened some path other than the one
// whose permissions Veil verified and reports. Only the sidecars are optional,
// and only their absence is tolerated; any other stat failure is an error.
func (s *Store) securePrivateFiles() error {
	for i, p := range []string{s.path, s.path + "-wal", s.path + "-shm"} {
		optional := i > 0
		if _, err := os.Lstat(p); err != nil {
			if optional && errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return fmt.Errorf("%w: stat %s: %w", ErrStore, p, err)
		}
		if err := paths.TightenPrivateFile(p); err != nil {
			return fmt.Errorf("%w: %w", ErrStore, err)
		}
	}
	return nil
}

// BackupPath returns the pre-migration backup written during Open, or "" if
// no migration was needed.
func (s *Store) BackupPath() string { return s.backupPath }

// Path returns the database path.
func (s *Store) Path() string { return s.path }

// Close releases the database handle.
//
// The WAL is checkpointed and truncated on the way out so a clean shutdown
// leaves the committed state in the main database file. That makes an
// external file-level copy of a stopped coordinator meaningful, which is what
// most operators reach for first.
func (s *Store) Close() error {
	if s.db == nil {
		return nil
	}
	// A checkpoint failure must not prevent the handle from closing, and it
	// is not a data-loss event: the WAL still holds the committed state and
	// the next open recovers it.
	_, _ = s.db.Exec("PRAGMA wal_checkpoint(TRUNCATE)")
	err := s.db.Close()
	s.db = nil
	return err
}

// timeLayout is a fixed-width UTC layout so stored timestamps sort
// lexicographically. Ordering authority still belongs to the per-channel
// sequence; this only keeps informational timestamps comparable.
const timeLayout = "2006-01-02T15:04:05.000000000Z"

// formatTime renders t for storage.
func formatTime(t time.Time) string { return t.UTC().Format(timeLayout) }

// parseTime reads a stored timestamp.
func parseTime(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, nil
	}
	return time.Parse(timeLayout, s)
}

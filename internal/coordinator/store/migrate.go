package store

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/Afterlife8191/veil-public/internal/coordinator/paths"
)

//go:embed migrations/*.sql
var migrationFS embed.FS

// ErrMigration reports a schema migration that could not be applied.
var ErrMigration = errors.New("schema migration")

// migration is one embedded, monotonic schema step.
//
// Migrations are embedded rather than read from disk so a deployed binary
// carries exactly the schema it was built and tested against. A schema file
// that could be edited beside the binary would make the effective schema a
// property of the machine rather than of the release.
type migration struct {
	version int
	name    string
	sql     string
}

// loadMigrations reads and orders the embedded migration set.
//
// Filenames are NNNN_name.sql and the numeric prefix is the target
// PRAGMA user_version. The set is validated to start at 1 and increase by
// exactly one each step: a gap would let a database claiming version 3 skip
// the work of version 2 and still look migrated.
func loadMigrations() ([]migration, error) {
	entries, err := fs.ReadDir(migrationFS, "migrations")
	if err != nil {
		return nil, fmt.Errorf("%w: read embedded migrations: %w", ErrMigration, err)
	}

	out := make([]migration, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".sql") {
			continue
		}
		prefix, rest, ok := strings.Cut(strings.TrimSuffix(e.Name(), ".sql"), "_")
		if !ok {
			return nil, fmt.Errorf("%w: migration %q is not NNNN_name.sql", ErrMigration, e.Name())
		}
		version, err := strconv.Atoi(prefix)
		if err != nil {
			return nil, fmt.Errorf("%w: migration %q has a non-numeric version: %w", ErrMigration, e.Name(), err)
		}
		body, err := migrationFS.ReadFile(filepath.Join("migrations", e.Name()))
		if err != nil {
			return nil, fmt.Errorf("%w: read %q: %w", ErrMigration, e.Name(), err)
		}
		out = append(out, migration{version: version, name: rest, sql: string(body)})
	}

	sort.Slice(out, func(i, j int) bool { return out[i].version < out[j].version })
	if err := validateMigrationSequence(out); err != nil {
		return nil, err
	}
	return out, nil
}

// validateMigrationSequence requires a non-empty set numbered 1..N with no
// gaps or duplicates.
//
// A gap is the dangerous case: a database stamped with version 3 would be
// considered fully migrated even though version 2's work never ran, and the
// missing tables would only surface later as a query failure against a
// database everything else believes is current.
func validateMigrationSequence(ms []migration) error {
	if len(ms) == 0 {
		return fmt.Errorf("%w: no migrations found", ErrMigration)
	}
	for i, m := range ms {
		if want := i + 1; m.version != want {
			return fmt.Errorf("%w: migrations must be contiguous from 1; found version %d where %d was expected",
				ErrMigration, m.version, want)
		}
	}
	return nil
}

// SchemaVersion returns the highest migration version this binary carries.
func SchemaVersion() (int, error) {
	ms, err := loadMigrations()
	if err != nil {
		return 0, err
	}
	return ms[len(ms)-1].version, nil
}

// userVersion reads PRAGMA user_version.
func userVersion(ctx context.Context, db *sql.DB) (int, error) {
	var v int
	if err := db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&v); err != nil {
		return 0, fmt.Errorf("read user_version: %w", err)
	}
	return v, nil
}

// migrate brings db from its current user_version up to the newest embedded
// migration, backing the database up first when there is anything to migrate.
//
// The guarantee, stated precisely because the two halves differ: if the backup
// cannot be made, or if any migration or the *in-transaction* verification
// fails, the original database is left exactly as it was. That is what
// the plan requires, and a half-migrated database is worse than an
// un-migrated one because the operator can no longer tell which version they
// are looking at.
//
// The post-commit re-read below is outside that guarantee. It is a diagnostic:
// if it fails, the migration has already committed and the database HAS
// changed. Its error says so explicitly rather than inheriting the sentence
// above.
func migrate(ctx context.Context, db *sql.DB, dbPath string) (backupPath string, err error) {
	ms, err := loadMigrations()
	if err != nil {
		return "", err
	}
	return migrateSet(ctx, db, dbPath, ms)
}

// migrateSet is migrate over an explicit migration list.
//
// The list is a parameter so the backup-and-verify path can be exercised
// against a real second migration. With only migration 1 embedded there is no
// upgrade that starts from a populated database, and the backup branch would
// otherwise ship untested — which is the branch that matters most.
func migrateSet(ctx context.Context, db *sql.DB, dbPath string, ms []migration) (backupPath string, err error) {
	if len(ms) == 0 {
		return "", fmt.Errorf("%w: empty migration set", ErrMigration)
	}
	target := ms[len(ms)-1].version

	current, err := userVersion(ctx, db)
	if err != nil {
		return "", err
	}
	if current == target {
		return "", nil
	}
	// A database from a newer binary must not be downgraded. Its schema may
	// contain tables and constraints this binary knows nothing about, and
	// running older migrations over it would corrupt them.
	if current > target {
		return "", fmt.Errorf("%w: database schema version %d is newer than this binary supports (%d); upgrade veil",
			ErrMigration, current, target)
	}

	// Only back up a database that already holds data. A fresh file has
	// nothing to lose and a zero-byte backup is just noise.
	if current > 0 {
		backupPath, err = backupDatabase(ctx, db, dbPath, current)
		if err != nil {
			return "", err
		}
	}

	if err := applyPending(ctx, db, ms, current, target); err != nil {
		return backupPath, err
	}

	// Re-read the committed state. This is a post-commit diagnostic, not part
	// of the rollback guarantee: verification already ran inside the
	// transaction, so anything caught here is a database that accepted a
	// commit and then disagreed about it. The database HAS changed by this
	// point, and the error says so rather than implying the original is
	// intact — the two failure modes need different operator responses, and
	// conflating them is how a "safe" migration report becomes untrue.
	if err := verifyMigrated(ctx, db, target); err != nil {
		// A migration from an empty database takes no backup, so do not name
		// one. Pointing an operator at a recovery copy that does not exist is
		// worse than telling them there is none.
		recovery := "no backup was taken because the database was empty before this migration"
		if backupPath != "" {
			recovery = fmt.Sprintf("the backup at %q is the pre-migration copy", backupPath)
		}
		return backupPath, fmt.Errorf(
			"%w: the migration to version %d committed, but verifying it afterwards failed; "+
				"the database has changed and %s: %w",
			ErrMigration, target, recovery, err)
	}
	return backupPath, nil
}

// applyPending runs every pending migration and its verification inside one
// transaction.
//
// A per-migration transaction would satisfy "no half-applied migration" but
// not "the original is unchanged": if migration N committed and N+1 failed,
// the live database would be left at N — a version no release ever shipped,
// which the operator cannot reason about and which no later run will roll
// back. One rollback boundary over the whole pending set is what makes
// the plan's guarantee exact: on any failure the database is still
// at the version it started from, with no artifact from a partial upgrade.
//
// SQLite makes this possible because its DDL is transactional. A future
// migration that genuinely cannot run inside a transaction (one toggling
// PRAGMA foreign_keys for a table rebuild, say) must not be added silently: it
// would need its own reviewed recovery story, since it forfeits this
// guarantee.
func applyPending(ctx context.Context, db *sql.DB, ms []migration, current, target int) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("%w: begin: %w", ErrMigration, err)
	}
	defer tx.Rollback() //nolint:errcheck // no-op once committed

	for _, m := range ms {
		if m.version <= current {
			continue
		}
		if _, err := tx.ExecContext(ctx, m.sql); err != nil {
			return fmt.Errorf("%w %d (%s): %w", ErrMigration, m.version, m.name, err)
		}
		// user_version does not accept a bound parameter, and the value is an
		// int from a validated filename, never caller input. Stamping every
		// step rather than only the last keeps the recorded version in step
		// with the schema at each point inside the transaction.
		if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version = %d", m.version)); err != nil {
			return fmt.Errorf("%w %d (%s): stamp version: %w", ErrMigration, m.version, m.name, err)
		}
	}

	// Verify the result rather than trusting the statements ran, and do it
	// while a rollback is still possible: a migration that left the wrong
	// version or an inconsistent schema must abort the upgrade, not be
	// reported after it has already been committed.
	if err := verifySchema(ctx, tx, target); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("%w: commit: %w", ErrMigration, err)
	}
	return nil
}

// querier is the subset of *sql.DB and *sql.Tx the verification needs.
type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// verifyMigrated confirms the recorded version and the schema's own integrity
// on the live database.
func verifyMigrated(ctx context.Context, db *sql.DB, target int) error {
	return verifySchema(ctx, db, target)
}

// verifySchema confirms the recorded version and the schema's own integrity.
func verifySchema(ctx context.Context, q querier, target int) error {
	var got int
	if err := q.QueryRowContext(ctx, "PRAGMA user_version").Scan(&got); err != nil {
		return fmt.Errorf("%w: read user_version: %w", ErrMigration, err)
	}
	if got != target {
		return fmt.Errorf("%w: user_version is %d after migrating, want %d", ErrMigration, got, target)
	}

	// foreign_key_check reports rows whose references do not resolve. It is
	// cheap on a freshly migrated database and catches a migration that
	// rebuilt a table without carrying its references across.
	rows, err := q.QueryContext(ctx, "PRAGMA foreign_key_check")
	if err != nil {
		return fmt.Errorf("%w: foreign_key_check: %w", ErrMigration, err)
	}
	defer rows.Close()
	if rows.Next() {
		return fmt.Errorf("%w: foreign_key_check reported dangling references after migrating", ErrMigration)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("%w: foreign_key_check: %w", ErrMigration, err)
	}
	return nil
}

// backupDatabase writes a consistent copy of the database beside it before a
// migration runs, and returns the backup path.
//
// The copy is produced with SQLite's own VACUUM INTO rather than a filesystem
// copy. A plain file copy of a WAL-mode database is not self-consistent: the
// committed state is split across the main file and the -wal sidecar, and
// copying them at different instants can yield a backup that no reader can
// recover. VACUUM INTO serializes a single consistent snapshot into one file.
func backupDatabase(ctx context.Context, db *sql.DB, dbPath string, fromVersion int) (string, error) {
	dir := filepath.Dir(dbPath)
	base := filepath.Base(dbPath)

	// A deterministic name keyed to the schema version being left behind, so
	// an operator can tell which backup belongs to which upgrade. A pre-
	// existing backup is never overwritten: it may be the only good copy.
	backupPath := filepath.Join(dir, fmt.Sprintf("%s.v%d.backup", base, fromVersion))
	for i := 1; ; i++ {
		if _, err := os.Lstat(backupPath); errors.Is(err, fs.ErrNotExist) {
			break
		} else if err != nil {
			return "", fmt.Errorf("%w: stat backup path: %w", ErrMigration, err)
		}
		backupPath = filepath.Join(dir, fmt.Sprintf("%s.v%d.backup.%d", base, fromVersion, i))
		if i > 1000 {
			return "", fmt.Errorf("%w: too many existing backups for %s", ErrMigration, base)
		}
	}

	if _, err := db.ExecContext(ctx, "VACUUM INTO ?", backupPath); err != nil {
		return "", fmt.Errorf("%w: back up %s to %s: %w", ErrMigration, dbPath, backupPath, err)
	}
	// VACUUM INTO creates the file honoring the umask, so tighten it: the
	// backup holds exactly the same private state as the database.
	if err := paths.TightenPrivateFile(backupPath); err != nil {
		return "", fmt.Errorf("%w: secure backup %s: %w", ErrMigration, backupPath, err)
	}
	if err := verifyBackup(ctx, backupPath, fromVersion); err != nil {
		return "", err
	}
	return backupPath, nil
}

// verifyBackup opens the backup independently and confirms it is a readable
// database at the expected schema version.
//
// Writing a file and assuming it is a valid backup is how unusable backups
// happen. This opens it as SQLite would on restore and runs a bounded
// integrity check.
func verifyBackup(ctx context.Context, backupPath string, wantVersion int) error {
	db, err := sql.Open(driverName, fileURI(backupPath, "_pragma=foreign_keys%281%29&mode=ro"))
	if err != nil {
		return fmt.Errorf("%w: open backup %s: %w", ErrMigration, backupPath, err)
	}
	defer db.Close()

	var got int
	if err := db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&got); err != nil {
		return fmt.Errorf("%w: read backup user_version: %w", ErrMigration, err)
	}
	if got != wantVersion {
		return fmt.Errorf("%w: backup %s reports schema version %d, want %d",
			ErrMigration, backupPath, got, wantVersion)
	}

	// quick_check is the bounded form of integrity_check: it skips the
	// expensive index cross-referencing but still detects structural damage.
	var result string
	if err := db.QueryRowContext(ctx, "PRAGMA quick_check(1)").Scan(&result); err != nil {
		return fmt.Errorf("%w: backup integrity check: %w", ErrMigration, err)
	}
	if result != "ok" {
		return fmt.Errorf("%w: backup %s failed its integrity check: %s", ErrMigration, backupPath, result)
	}
	return nil
}

// copyFile is used by tests and restore tooling to duplicate a quiesced
// database file. It is deliberately not used for backups; see backupDatabase.
func copyFile(dst, src string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, paths.FileMode)
	if err != nil {
		return err
	}
	defer out.Close()
	if _, err := io.Copy(out, in); err != nil {
		return err
	}
	return out.Sync()
}

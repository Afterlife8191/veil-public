package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
)

// seedV3 builds a database at migration 3 holding a channel, a binding, a
// human message with its chain, and a mention job.
//
// It is a genuine pre-upgrade database rather than an empty one. The lesson
// was that a migration test which only ever runs forward from empty is not a
// migration test: the live upgrade of a populated database found what the
// automated test initially did not.
func seedV3(t *testing.T) (*sql.DB, string) {
	t.Helper()
	ctx := context.Background()
	ms := mustLoad(t)
	if len(ms) < 4 {
		t.Skip("no fourth migration to test")
	}

	dbPath := filepath.Join(t.TempDir(), "veil.db")
	db, err := sql.Open(driverName, dsn(Options{Path: dbPath}))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	if _, err := migrateSet(ctx, db, dbPath, ms[:3]); err != nil {
		t.Fatalf("migrate to v3: %v", err)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		`INSERT INTO channels (id,name,root,dispatch_mode,lifecycle,max_handoff_depth,
		   max_jobs_per_chain,max_queued_per_binding,max_message_bytes,max_context_bytes,
		   hourly_turn_budget,hourly_token_budget,next_seq,created_at,updated_at)
		 VALUES ('c1','project-a','/p','auto','active',8,16,100,65536,131072,0,0,2,'t','t')`,
		`INSERT INTO bindings (id,channel_id,role,provider,executable,worker_state,
		   transport,confinement,enabled,created_at,updated_at)
		 VALUES ('b1','c1','builder','claude','/usr/bin/claude','stopped',
		         'resumable','provider-policy',1,'t','t')`,
		`INSERT INTO chains (id,channel_id,root_message_id,job_count,state,created_at)
		 VALUES ('h1','c1','m1',1,'active','t')`,
		`INSERT INTO messages (id,channel_id,seq,kind,origin,author_type,body,chain_id,created_at)
		 VALUES ('m1','c1',1,'chat','native','human','@builder go','h1','t')`,
		`INSERT INTO mentions (id,message_id,channel_id,target_role,task,requested_priority,
		   effective_priority,resolution,resolution_detail,job_id,created_at)
		 VALUES ('x1','m1','c1','builder','go','normal','normal','resolved','','j1','t')`,
		`INSERT INTO jobs (id,channel_id,binding_id,kind,chain_id,handoff_depth,
		   origin_mention_id,state,priority,queue_seq,created_at,updated_at)
		 VALUES ('j1','c1','b1','mention','h1',0,'x1','queued','normal',1,'t','t')`,
	} {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("seed %.60s: %v", stmt, err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit seed: %v", err)
	}
	return db, dbPath
}

func TestMigrationFourUpgradesAPopulatedV3Database(t *testing.T) {
	ctx := context.Background()
	db, dbPath := seedV3(t)

	if _, err := migrateSet(ctx, db, dbPath, mustLoad(t)); err != nil {
		t.Fatalf("migrate to v4: %v", err)
	}

	// The existing mention job survives with a NULL task, which is the value
	// its kind requires.
	var task sql.NullString
	if err := db.QueryRowContext(ctx, `SELECT system_task FROM jobs WHERE id = 'j1'`).Scan(&task); err != nil {
		t.Fatalf("read migrated job: %v", err)
	}
	if task.Valid {
		t.Fatalf("mention job gained a system task %q", task.String)
	}

	// A state transition on that row re-evaluates every CHECK, which is how a
	// row left in a constraint-violating state by an ALTER would surface. It
	// must not.
	if _, err := db.ExecContext(ctx,
		`UPDATE jobs SET state = 'starting', updated_at = 'u' WHERE id = 'j1'`); err != nil {
		t.Fatalf("transitioning a pre-migration job failed: %v", err)
	}

	// And the new constraint is live for new writes.
	_, err := db.ExecContext(ctx, `INSERT INTO jobs
		(id,channel_id,binding_id,kind,chain_id,handoff_depth,origin_mention_id,
		 system_task,state,priority,queue_seq,created_at,updated_at)
		VALUES ('j2','c1','b1','system','h1',0,NULL,NULL,'queued','urgent',2,'t','t')`)
	if err == nil {
		t.Fatal("a system job with no task was accepted after migration 4")
	}
	if !strings.Contains(err.Error(), "system_task") {
		t.Fatalf("err = %v, want the system_task constraint", err)
	}
}

// SQLite does not re-validate existing rows when a CHECK arrives with a new
// column, so a system job predating migration 4 would sit in a forbidden state
// and fail on its next transition rather than here. The migration asserts the
// absence instead of assuming it.
func TestMigrationFourRefusesAPreexistingSystemJob(t *testing.T) {
	ctx := context.Background()
	db, dbPath := seedV3(t)

	if _, err := db.ExecContext(ctx, `INSERT INTO jobs
		(id,channel_id,binding_id,kind,chain_id,handoff_depth,origin_mention_id,
		 state,priority,queue_seq,created_at,updated_at)
		VALUES ('j9','c1','b1','system','h1',0,NULL,'queued','normal',9,'t','t')`); err != nil {
		t.Fatalf("seed a v3 system job: %v", err)
	}

	if _, err := migrateSet(ctx, db, dbPath, mustLoad(t)); err == nil {
		t.Fatal("migration 4 accepted a database holding a taskless system job")
	}

	// The refusal leaves the database exactly as it was, which is what makes it
	// safe to fail here rather than later.
	v, err := userVersion(ctx, db)
	if err != nil {
		t.Fatalf("userVersion: %v", err)
	}
	if v != 3 {
		t.Fatalf("user_version = %d after a failed migration, want 3", v)
	}
	var n int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM jobs`).Scan(&n); err != nil {
		t.Fatalf("count jobs: %v", err)
	}
	if n != 2 {
		t.Fatalf("job count = %d, want the seeded 2 untouched", n)
	}
}

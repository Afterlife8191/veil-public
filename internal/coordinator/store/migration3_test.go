package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
)

// TestMigrationThreeUpgradesAPopulatedV2Database is the upgrade path for the
// two Planner rulings of 2026-08-06.
//
// Migration 3 rebuilds `messages` and `mentions`, and rebuilding a table whose
// children cascade is where a migration loses rows without saying so: dropping
// `messages` takes every mention and every finding with it. This walks a
// database that holds one of each and checks what came back.
func TestMigrationThreeUpgradesAPopulatedV2Database(t *testing.T) {
	ctx := context.Background()
	ms := mustLoad(t)
	if len(ms) < 3 {
		t.Skip("no third migration to test")
	}

	dbPath := filepath.Join(t.TempDir(), "veil.db")
	db, err := sql.Open(driverName, dsn(Options{Path: dbPath}))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()

	// Stop at migration 2: a genuine pre-upgrade database, with the schema a
	// developer machine is actually holding today.
	if _, err := migrateSet(ctx, db, dbPath, ms[:2]); err != nil {
		t.Fatalf("migrate to v2: %v", err)
	}

	// A channel, a human message with its chain and a mention, a finding
	// attached to that message, a finding attached to nothing (a refused post),
	// and an administrative system event with the chain the old schema forced
	// it to mint.
	// One transaction: chains and messages reference each other, and their
	// deferred constraints are only satisfiable once both sides exist.
	seedTx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		`INSERT INTO channels (id,name,root,dispatch_mode,lifecycle,max_handoff_depth,
		   max_jobs_per_chain,max_queued_per_binding,max_message_bytes,max_context_bytes,
		   hourly_turn_budget,hourly_token_budget,next_seq,created_at,updated_at)
		 VALUES ('c1','project-a','/p','manual','active',8,16,100,65536,131072,0,0,3,'t','t')`,
		`INSERT INTO chains (id,channel_id,root_message_id,job_count,state,created_at)
		 VALUES ('h1','c1','m1',0,'active','t')`,
		`INSERT INTO chains (id,channel_id,root_message_id,job_count,state,created_at)
		 VALUES ('s1','c1','m2',0,'active','t')`,
		`INSERT INTO messages (id,channel_id,seq,kind,origin,author_type,body,chain_id,created_at)
		 VALUES ('m1','c1',1,'chat','native','human','hello @builder','h1','t')`,
		`INSERT INTO messages (id,channel_id,seq,kind,origin,author_type,body,chain_id,created_at)
		 VALUES ('m2','c1',2,'system_event','native','system','dispatch mode set to manual','s1','t')`,
		`INSERT INTO mentions (id,message_id,channel_id,target_role,task,requested_priority,
		   effective_priority,resolution,resolution_detail,created_at)
		 VALUES ('x1','m1','c1','archivist','do it','normal','normal','unknown_role','no such role','t')`,
		// A mention that carries work, and the job that carries it back. The
		// two reference each other, and both references are deferred, so this
		// is the cycle a rebuild has to survive: `mentions.job_id` names a job
		// whose `origin_mention_id` names the mention. A jobless mention alone
		// would not exercise it (R3 comment 3).
		`INSERT INTO bindings (id,channel_id,role,provider,executable,worker_state,
		   transport,confinement,enabled,created_at,updated_at)
		 VALUES ('b1','c1','builder','claude','/usr/bin/claude','stopped',
		         'resumable','provider-policy',1,'t','t')`,
		`INSERT INTO jobs (id,channel_id,binding_id,kind,chain_id,handoff_depth,state,
		   quarantine_cause,priority,origin_mention_id,created_at,updated_at)
		 VALUES ('j1','c1','b1','mention','h1',0,'quarantined','policy','normal','x2','t','t')`,
		`INSERT INTO mentions (id,message_id,channel_id,target_role,task,requested_priority,
		   effective_priority,resolution,resolution_detail,job_id,created_at)
		 VALUES ('x2','m1','c1','builder','handle it','normal','normal',
		         'quarantined_policy','handoff builder -> reviewer is not allowed','j1','t')`,
		`INSERT INTO findings (id,channel_id,message_id,category,rule,confidence,disposition,
		   location,redacted_snippet,created_at)
		 VALUES ('f1','c1','m1','injection','injection/ignore-previous','medium','quarantine','body:L1','igno…ns','t')`,
		`INSERT INTO findings (id,channel_id,category,rule,confidence,disposition,
		   location,redacted_snippet,created_at)
		 VALUES ('f2','c1','secret','secret/aws-access-key','high','reject','body:L1','AKIA…LE','t')`,
	} {
		if _, err := seedTx.ExecContext(ctx, stmt); err != nil {
			_ = seedTx.Rollback()
			t.Fatalf("seed: %v\n%s", err, stmt)
		}
	}
	if err := seedTx.Commit(); err != nil {
		t.Fatalf("seed commit: %v", err)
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

	// The administrative event lost its chain; the human message kept its own.
	var chain sql.NullString
	if err := db.QueryRowContext(ctx, `SELECT chain_id FROM messages WHERE id = 'm2'`).Scan(&chain); err != nil {
		t.Fatalf("read system message: %v", err)
	}
	if chain.Valid {
		t.Errorf("the administrative event still carries chain %q", chain.String)
	}
	if err := db.QueryRowContext(ctx, `SELECT chain_id FROM messages WHERE id = 'm1'`).Scan(&chain); err != nil {
		t.Fatalf("read human message: %v", err)
	}
	if !chain.Valid || chain.String != "h1" {
		t.Errorf("the human message's chain = %v, want h1", chain)
	}

	// The chain that existed only to root that event is gone; the human one is
	// not.
	for id, want := range map[string]int{"s1": 0, "h1": 1} {
		var n int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM chains WHERE id = ?`, id).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != want {
			t.Errorf("chain %s rows = %d, want %d", id, n, want)
		}
	}

	// Nothing the cascade touched was lost. This is the assertion the rebuild
	// exists to earn: `mentions.message_id` and `findings.message_id` are ON
	// DELETE CASCADE, so a rebuild that dropped `messages` naively would leave
	// both tables empty and the migration would still report success.
	for _, tc := range []struct{ table, id string }{
		{"mentions", "x1"}, {"mentions", "x2"}, {"jobs", "j1"},
		{"findings", "f1"}, {"findings", "f2"},
	} {
		var n int
		// nolint:gosec // table is a test literal
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM `+tc.table+` WHERE id = ?`, tc.id).Scan(&n); err != nil {
			t.Fatal(err)
		}
		if n != 1 {
			t.Errorf("%s row %s survived %d times, want 1", tc.table, tc.id, n)
		}
	}
	var detail string
	if err := db.QueryRowContext(ctx,
		`SELECT resolution_detail FROM mentions WHERE id = 'x1'`).Scan(&detail); err != nil {
		t.Fatal(err)
	}
	if detail != "no such role" {
		t.Errorf("the rebuild altered a mention's detail: %q", detail)
	}

	// The mention↔job cycle still closes both ways. A rebuild that dropped one
	// side would commit only if the deferred checks were satisfied, so this is
	// really asking whether the row came back pointing where it did before.
	var jobID, originMention string
	if err := db.QueryRowContext(ctx,
		`SELECT m.job_id, j.origin_mention_id FROM mentions m
		 JOIN jobs j ON j.id = m.job_id WHERE m.id = 'x2'`).Scan(&jobID, &originMention); err != nil {
		t.Fatalf("read the mention/job cycle: %v", err)
	}
	if jobID != "j1" || originMention != "x2" {
		t.Errorf("cycle = mention x2 -> job %q -> mention %q, want j1 and x2", jobID, originMention)
	}
	// A denied handoff is still an overridable policy quarantine, which is what
	// the design keeps instead of the resolution value migration 3 removed.
	var resolution, state, cause string
	if err := db.QueryRowContext(ctx,
		`SELECT m.resolution, j.state, j.quarantine_cause FROM mentions m
		 JOIN jobs j ON j.id = m.job_id WHERE m.id = 'x2'`).Scan(&resolution, &state, &cause); err != nil {
		t.Fatal(err)
	}
	if resolution != "quarantined_policy" || state != "quarantined" || cause != "policy" {
		t.Errorf("denied handoff = %s/%s(%s), want quarantined_policy/quarantined(policy)",
			resolution, state, cause)
	}

	// The new constraints are live: only a system event may be chainless, and
	// the retired resolution is no longer a legal value.
	if _, err := db.ExecContext(ctx,
		`INSERT INTO messages (id,channel_id,seq,kind,origin,author_type,body,created_at)
		 VALUES ('m3','c1',3,'chat','native','human','no chain','t')`); err == nil {
		t.Error("a chainless human message was accepted")
	}
	if _, err := db.ExecContext(ctx,
		`INSERT INTO mentions (id,message_id,channel_id,target_role,task,requested_priority,
		   effective_priority,resolution,created_at)
		 VALUES ('x2','m1','c1','archivist','x','normal','normal','forbidden_handoff','t')`); err == nil {
		t.Error("the retired forbidden_handoff resolution was accepted")
	}

	// A chainless *system* event is what the migration exists to permit.
	if _, err := db.ExecContext(ctx,
		`INSERT INTO messages (id,channel_id,seq,kind,origin,author_type,body,created_at)
		 VALUES ('m4','c1',4,'system_event','native','system','handoff allowed','t')`); err != nil {
		t.Errorf("a chainless system event was refused: %v", err)
	}
}

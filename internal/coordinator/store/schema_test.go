package store

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// These tests exercise the schema itself rather than Go helpers. The point is
// the plan's exit gate: "no higher layer needs raw SQL to preserve an
// invariant". Each invariant below is enforced by the database, so a future
// service or scheduler bug cannot violate it even by writing SQL directly.

const (
	testChannelID = "0199f94c-e53e-70e3-9fe4-3e90b0ce0685"
	testBindingID = "0199f94c-e53e-70e3-9fe4-3e90b0ce0686"
	testRevID     = "0199f94c-e53e-70e3-9fe4-3e90b0ce0687"
	testChainID   = "0199f94c-e53e-70e3-9fe4-3e90b0ce0688"
	testMessageID = "0199f94c-e53e-70e3-9fe4-3e90b0ce0689"
	testDigest    = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
)

// seed inserts a channel, an enabled binding, an active config revision, and
// a chain with its root human message.
func seed(t *testing.T, s *Store) {
	t.Helper()
	ctx := context.Background()
	exec(t, s, `INSERT INTO channels (id,name,root,dispatch_mode,lifecycle,
	      max_handoff_depth,max_jobs_per_chain,max_queued_per_binding,
	      max_message_bytes,max_context_bytes,next_seq,created_at,updated_at)
	    VALUES (?,'project-a','/p/project-a','manual','active',8,16,100,65536,131072,2,'t','t')`,
		testChannelID)

	exec(t, s, `INSERT INTO bindings (id,channel_id,role,provider,executable,
	      worker_state,transport,confinement,enabled,created_at,updated_at)
	    VALUES (?,?,'builder','codex','/usr/bin/codex','stopped','resumable','provider-policy',1,'t','t')`,
		testBindingID, testChannelID)

	exec(t, s, `INSERT INTO binding_config_revisions
	      (id,binding_id,revision,profile,instructions_digest,created_at,activated_at)
	    VALUES (?,?,1,'workspace',?,'t','t')`, testRevID, testBindingID, testDigest)

	// The chain and its root message reference each other, so they go in one
	// transaction and resolve at commit through the deferred foreign keys.
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO chains (id,channel_id,root_message_id,job_count,state,created_at)
	    VALUES (?,?,?,0,'active','t')`, testChainID, testChannelID, testMessageID); err != nil {
		tx.Rollback()
		t.Fatalf("insert chain: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO messages (id,channel_id,seq,kind,origin,author_type,body,chain_id,created_at)
	    VALUES (?,?,1,'chat','native','human','hello',?,'t')`,
		testMessageID, testChannelID, testChainID); err != nil {
		tx.Rollback()
		t.Fatalf("insert message: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit seed: %v", err)
	}
}

func exec(t *testing.T, s *Store, query string, args ...any) {
	t.Helper()
	if _, err := s.db.Exec(query, args...); err != nil {
		t.Fatalf("exec %s: %v", firstLine(query), err)
	}
}

// mustReject runs a statement that the schema must refuse.
func mustReject(t *testing.T, s *Store, why, query string, args ...any) {
	t.Helper()
	if _, err := s.db.Exec(query, args...); err == nil {
		t.Fatalf("the database accepted a row it must reject: %s", why)
	}
}

func firstLine(q string) string {
	q = strings.TrimSpace(q)
	if i := strings.IndexByte(q, '\n'); i > 0 {
		return q[:i]
	}
	return q
}

func TestSchemaCreatesEveryTable(t *testing.T) {
	s := testStore(t)

	// Every table named in the design, plus the two support tables
	// the transactional operations need.
	want := []string{
		"attempt_events", "binding_config_revisions", "bindings", "chains",
		"channels", "counters", "findings", "handoff_rules", "idempotency_keys",
		"job_attempts", "job_events", "jobs", "mentions", "messages",
	}
	rows, err := s.db.Query(`SELECT name FROM sqlite_master WHERE type='table'
	                         AND name NOT LIKE 'sqlite_%' ORDER BY name`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	got := map[string]bool{}
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		got[n] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	for _, w := range want {
		if !got[w] {
			t.Errorf("table %q is missing from migration 1", w)
		}
	}
}

// TestSchemaTablesAreStrict proves every table rejects a value of the wrong
// type rather than coercing it, which is what keeps an enum column from
// quietly holding an integer.
func TestSchemaTablesAreStrict(t *testing.T) {
	s := testStore(t)
	rows, err := s.db.Query(`SELECT name, sql FROM sqlite_master WHERE type='table'
	                         AND name NOT LIKE 'sqlite_%'`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var name, ddl string
		if err := rows.Scan(&name, &ddl); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(strings.ToUpper(ddl), "STRICT") {
			t.Errorf("table %q is not STRICT", name)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}

	seed(t, s)
	// A STRICT table must refuse a TEXT value in an INTEGER column.
	mustReject(t, s, "text in an integer column",
		`INSERT INTO counters(name,value) VALUES('bad','not-a-number')`)
}

// TestOneActiveJobPerBinding is the store-level half of acceptance scenarios
// 5 and 16: two scheduler workers racing one binding cannot both start work.
func TestOneActiveJobPerBinding(t *testing.T) {
	s := testStore(t)
	seed(t, s)

	insertJob := func(id, state string, queueSeq any) error {
		_, err := s.db.Exec(`INSERT INTO jobs (id,channel_id,binding_id,kind,chain_id,
		      handoff_depth,system_task,state,priority,queue_seq,created_at,updated_at)
		    VALUES (?,?,?,'system',?,0,'rollover_summary',?,'normal',?,'t','t')`,
			id, testChannelID, testBindingID, testChainID, state, queueSeq)
		return err
	}

	if err := insertJob("0199f94c-e53e-70e3-9fe4-3e90b0ce0701", "running", nil); err != nil {
		t.Fatalf("first running job: %v", err)
	}
	if err := insertJob("0199f94c-e53e-70e3-9fe4-3e90b0ce0702", "running", nil); err == nil {
		t.Fatal("a second running job was accepted for the same binding")
	}
	// starting counts against the same slot as running.
	if err := insertJob("0199f94c-e53e-70e3-9fe4-3e90b0ce0703", "starting", nil); err == nil {
		t.Fatal("a starting job was accepted alongside a running one")
	}
	// Queued jobs are unlimited by this index; they are the durable queue.
	if err := insertJob("0199f94c-e53e-70e3-9fe4-3e90b0ce0704", "queued", 1); err != nil {
		t.Fatalf("queued job rejected: %v", err)
	}
	if err := insertJob("0199f94c-e53e-70e3-9fe4-3e90b0ce0705", "queued", 2); err != nil {
		t.Fatalf("second queued job rejected: %v", err)
	}

	// A different binding runs concurrently — channels and bindings are only
	// serialized against themselves.
	other := "0199f94c-e53e-70e3-9fe4-3e90b0ce0710"
	exec(t, s, `INSERT INTO bindings (id,channel_id,role,provider,executable,
	      worker_state,transport,confinement,enabled,created_at,updated_at)
	    VALUES (?,?,'reviewer','claude','/usr/bin/claude','stopped','warm','provider-policy',1,'t','t')`,
		other, testChannelID)
	if _, err := s.db.Exec(`INSERT INTO jobs (id,channel_id,binding_id,kind,chain_id,
	      handoff_depth,system_task,state,priority,created_at,updated_at)
	    VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0711',?,?,'system',?,0,'rollover_summary','running','normal','t','t')`,
		testChannelID, other, testChainID); err != nil {
		t.Fatalf("a second binding could not run concurrently: %v", err)
	}

	// Once the first job leaves the active states, the slot frees up.
	exec(t, s, `UPDATE jobs SET state='completed' WHERE id='0199f94c-e53e-70e3-9fe4-3e90b0ce0701'`)
	if err := insertJob("0199f94c-e53e-70e3-9fe4-3e90b0ce0706", "running", nil); err != nil {
		t.Fatalf("the active slot did not free after completion: %v", err)
	}
}

// TestOneEnabledBindingPerRole covers the design, which is what makes @role
// deterministic.
func TestOneEnabledBindingPerRole(t *testing.T) {
	s := testStore(t)
	seed(t, s)

	insert := func(id string, enabled int) error {
		_, err := s.db.Exec(`INSERT INTO bindings (id,channel_id,role,provider,executable,
		      worker_state,transport,confinement,enabled,created_at,updated_at)
		    VALUES (?,?,'builder','claude','/usr/bin/claude','stopped','warm','provider-policy',?,'t','t')`,
			id, testChannelID, enabled)
		return err
	}

	if err := insert("0199f94c-e53e-70e3-9fe4-3e90b0ce0720", 1); err == nil {
		t.Fatal("a second enabled binding for the same role was accepted")
	}
	// A disabled binding may coexist, so history survives a replacement.
	if err := insert("0199f94c-e53e-70e3-9fe4-3e90b0ce0721", 0); err != nil {
		t.Fatalf("a disabled binding was rejected: %v", err)
	}
	if err := insert("0199f94c-e53e-70e3-9fe4-3e90b0ce0722", 0); err != nil {
		t.Fatalf("a second disabled binding was rejected: %v", err)
	}
}

// TestOnePendingConfigRevisionPerBinding covers the design: a newer change visibly
// supersedes an older pending revision, and only the newest activates.
func TestOnePendingConfigRevisionPerBinding(t *testing.T) {
	s := testStore(t)
	seed(t, s)

	pending := func(id string, rev int) error {
		_, err := s.db.Exec(`INSERT INTO binding_config_revisions
		      (id,binding_id,revision,profile,instructions_digest,created_at)
		    VALUES (?,?,?,'workspace',?,'t')`, id, testBindingID, rev, testDigest)
		return err
	}

	if err := pending("0199f94c-e53e-70e3-9fe4-3e90b0ce0730", 2); err != nil {
		t.Fatalf("first pending revision rejected: %v", err)
	}
	if err := pending("0199f94c-e53e-70e3-9fe4-3e90b0ce0731", 3); err == nil {
		t.Fatal("two live pending revisions were accepted for one binding")
	}
	// Superseding the older one makes room for the newer.
	exec(t, s, `UPDATE binding_config_revisions SET superseded_at='t'
	            WHERE id='0199f94c-e53e-70e3-9fe4-3e90b0ce0730'`)
	if err := pending("0199f94c-e53e-70e3-9fe4-3e90b0ce0732", 3); err != nil {
		t.Fatalf("a newer pending revision was rejected after superseding: %v", err)
	}

	// Revision numbers are monotonic per binding.
	mustReject(t, s, "duplicate revision number for one binding",
		`INSERT INTO binding_config_revisions (id,binding_id,revision,profile,instructions_digest,created_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0733',?,1,'workspace',?,'t')`,
		testBindingID, testDigest)

	// A revision cannot be both activated and superseded.
	mustReject(t, s, "activated and superseded at once",
		`INSERT INTO binding_config_revisions
		   (id,binding_id,revision,profile,instructions_digest,created_at,activated_at,superseded_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0734',?,9,'workspace',?,'t','t','t')`,
		testBindingID, testDigest)
}

// TestMessageIdempotencyConstraint is the store-level half of acceptance
// scenario 18: a retried post cannot append a second message.
func TestMessageIdempotencyConstraint(t *testing.T) {
	s := testStore(t)
	seed(t, s)

	insert := func(id string, seq int, key any) error {
		_, err := s.db.Exec(`INSERT INTO messages
		      (id,channel_id,seq,kind,origin,author_type,body,chain_id,request_key,created_at)
		    VALUES (?,?,?,'chat','native','human','hi',?,?,'t')`,
			id, testChannelID, seq, testChainID, key)
		return err
	}

	if err := insert("0199f94c-e53e-70e3-9fe4-3e90b0ce0740", 2, "post-1"); err != nil {
		t.Fatalf("first post: %v", err)
	}
	// Same key, different id and seq: the retry must be refused.
	if err := insert("0199f94c-e53e-70e3-9fe4-3e90b0ce0741", 3, "post-1"); err == nil {
		t.Fatal("a duplicate idempotency key created a second message")
	}
	// A different key is fine.
	if err := insert("0199f94c-e53e-70e3-9fe4-3e90b0ce0742", 3, "post-2"); err != nil {
		t.Fatalf("a distinct key was rejected: %v", err)
	}
	// Coordinator-generated messages carry no key; NULLs stay distinct, so
	// many may coexist.
	if err := insert("0199f94c-e53e-70e3-9fe4-3e90b0ce0743", 4, nil); err != nil {
		t.Fatalf("first keyless message: %v", err)
	}
	if err := insert("0199f94c-e53e-70e3-9fe4-3e90b0ce0744", 5, nil); err != nil {
		t.Fatalf("a second keyless message was rejected: %v", err)
	}

	// The channel sequence is unique per channel.
	mustReject(t, s, "duplicate channel sequence",
		`INSERT INTO messages (id,channel_id,seq,kind,origin,author_type,body,chain_id,created_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0745',?,2,'chat','native','human','x',?,'t')`,
		testChannelID, testChainID)
}

// TestMessageAuthorshipAndTombstoneChecks covers the design at the
// database level.
func TestMessageAuthorshipAndTombstoneChecks(t *testing.T) {
	s := testStore(t)
	seed(t, s)

	base := `INSERT INTO messages (id,channel_id,seq,kind,origin,author_type,body,chain_id,
	           author_id,withheld_finding_id,legacy_json,created_at) VALUES `

	mustReject(t, s, "system message claiming an author",
		base+`('0199f94c-e53e-70e3-9fe4-3e90b0ce0750',?,10,'system_event','native','system','x',?,?,NULL,NULL,'t')`,
		testChannelID, testChainID, testBindingID)

	mustReject(t, s, "agent message without a binding",
		base+`('0199f94c-e53e-70e3-9fe4-3e90b0ce0751',?,11,'chat','native','agent','x',?,NULL,NULL,NULL,'t')`,
		testChannelID, testChainID)

	// The single most important one: a withheld tombstone must not carry the
	// content the gate refused to store.
	mustReject(t, s, "withheld tombstone carrying a body",
		base+`('0199f94c-e53e-70e3-9fe4-3e90b0ce0752',?,12,'withheld','native','human','AKIAIOSFODNN7EXAMPLE',?,NULL,NULL,NULL,'t')`,
		testChannelID, testChainID)

	mustReject(t, s, "withheld tombstone without a finding reference",
		base+`('0199f94c-e53e-70e3-9fe4-3e90b0ce0753',?,13,'withheld','native','human','',?,NULL,NULL,NULL,'t')`,
		testChannelID, testChainID)

	mustReject(t, s, "native message carrying legacy v1 metadata",
		base+`('0199f94c-e53e-70e3-9fe4-3e90b0ce0754',?,14,'chat','native','human','x',?,NULL,NULL,'{"from":"a"}','t')`,
		testChannelID, testChainID)
}

// TestMentionConstraints covers the design's duplicate-target rule, the
// downward-only priority clamp, and resolution/job agreement.
func TestMentionConstraints(t *testing.T) {
	s := testStore(t)
	seed(t, s)

	exec(t, s, `INSERT INTO mentions (id,message_id,channel_id,target_role,task,
	      requested_priority,effective_priority,resolution,created_at)
	    VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0760',?,?,'reviewer','review',
	            'normal','normal','unknown_role','t')`, testMessageID, testChannelID)

	mustReject(t, s, "the same role targeted twice by one message",
		`INSERT INTO mentions (id,message_id,channel_id,target_role,task,
		   requested_priority,effective_priority,resolution,created_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0761',?,?,'reviewer','again',
		         'normal','normal','unknown_role','t')`, testMessageID, testChannelID)

	mustReject(t, s, "priority escalated rather than clamped",
		`INSERT INTO mentions (id,message_id,channel_id,target_role,task,
		   requested_priority,effective_priority,resolution,created_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0762',?,?,'releaser','x',
		         'normal','urgent','unknown_role','t')`, testMessageID, testChannelID)

	mustReject(t, s, "resolved mention with no job",
		`INSERT INTO mentions (id,message_id,channel_id,target_role,task,
		   requested_priority,effective_priority,resolution,created_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0763',?,?,'planner','x',
		         'normal','normal','resolved','t')`, testMessageID, testChannelID)

	// An agent's urgent request clamped to normal is legal and keeps both
	// values, which is how the downgrade stays visible.
	exec(t, s, `INSERT INTO mentions (id,message_id,channel_id,target_role,task,
	      requested_priority,effective_priority,resolution,created_at)
	    VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0764',?,?,'releaser','x',
	            'urgent','normal','self_mention','t')`, testMessageID, testChannelID)

	// A denied handoff has no vocabulary of its own: the design resolves it as a
	// policy quarantine so the work stays owner-recoverable, and migration 3
	// removed the value that said otherwise.
	mustReject(t, s, "the retired forbidden_handoff resolution",
		`INSERT INTO mentions (id,message_id,channel_id,target_role,task,
		   requested_priority,effective_priority,resolution,created_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0765',?,?,'archivist','x',
		         'normal','normal','forbidden_handoff','t')`, testMessageID, testChannelID)
}

// TestJobConstraints covers the quarantine cause pairing, the mention/system
// origin pairing, and the exactly-once mention-to-job rule.
func TestJobConstraints(t *testing.T) {
	s := testStore(t)
	seed(t, s)

	mustReject(t, s, "quarantined job with no cause",
		`INSERT INTO jobs (id,channel_id,binding_id,kind,chain_id,handoff_depth,system_task,state,priority,created_at,updated_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0770',?,?,'system',?,0,'rollover_summary','quarantined','normal','t','t')`,
		testChannelID, testBindingID, testChainID)

	mustReject(t, s, "non-quarantined job carrying a cause",
		`INSERT INTO jobs (id,channel_id,binding_id,kind,chain_id,handoff_depth,system_task,state,
		   quarantine_cause,priority,queue_seq,created_at,updated_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0771',?,?,'system',?,0,'rollover_summary','queued','policy','normal',1,'t','t')`,
		testChannelID, testBindingID, testChainID)

	mustReject(t, s, "system job claiming an origin mention",
		`INSERT INTO jobs (id,channel_id,binding_id,kind,chain_id,handoff_depth,system_task,
		   origin_mention_id,state,priority,created_at,updated_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0772',?,?,'system',?,0,'rollover_summary',
		         '0199f94c-e53e-70e3-9fe4-3e90b0ce0760','completed','normal','t','t')`,
		testChannelID, testBindingID, testChainID)

	mustReject(t, s, "mention job with no origin mention",
		`INSERT INTO jobs (id,channel_id,binding_id,kind,chain_id,handoff_depth,state,priority,created_at,updated_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0773',?,?,'mention',?,0,'completed','normal','t','t')`,
		testChannelID, testBindingID, testChainID)

	mustReject(t, s, "queued job with no queue ticket",
		`INSERT INTO jobs (id,channel_id,binding_id,kind,chain_id,handoff_depth,system_task,state,priority,created_at,updated_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0774',?,?,'system',?,0,'rollover_summary','queued','normal','t','t')`,
		testChannelID, testBindingID, testChainID)

	// Exactly-once mention-to-job: one mention cannot spawn two jobs.
	//
	// The mention and its job reference each other, so they must be created
	// in one transaction — which is exactly what the design requires of the append
	// operation. Inserting them in autocommit fails, because a deferred
	// foreign key is still checked when the implicit transaction commits.
	mentionID := "0199f94c-e53e-70e3-9fe4-3e90b0ce0775"
	jobID := "0199f94c-e53e-70e3-9fe4-3e90b0ce0776"
	tx, err := s.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO mentions (id,message_id,channel_id,target_role,task,
	      requested_priority,effective_priority,resolution,job_id,created_at)
	    VALUES (?,?,?,'builder','do it','normal','normal','resolved',?,'t')`,
		mentionID, testMessageID, testChannelID, jobID); err != nil {
		tx.Rollback()
		t.Fatalf("insert mention: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO jobs (id,channel_id,binding_id,kind,chain_id,handoff_depth,
	      origin_mention_id,state,priority,queue_seq,created_at,updated_at)
	    VALUES (?,?,?,'mention',?,0,?,'queued','normal',1,'t','t')`,
		jobID, testChannelID, testBindingID, testChainID, mentionID); err != nil {
		tx.Rollback()
		t.Fatalf("insert job: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit mention and job together: %v", err)
	}

	mustReject(t, s, "a second job created from the same mention",
		`INSERT INTO jobs (id,channel_id,binding_id,kind,chain_id,handoff_depth,
		   origin_mention_id,state,priority,queue_seq,created_at,updated_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0777',?,?,'mention',?,0,?,'queued','normal',2,'t','t')`,
		testChannelID, testBindingID, testChainID, mentionID)
}

// TestJobEventOverrideRequiresReason covers acceptance scenario 24 at the
// database level.
func TestJobEventOverrideRequiresReason(t *testing.T) {
	s := testStore(t)
	seed(t, s)
	jobID := "0199f94c-e53e-70e3-9fe4-3e90b0ce0780"
	exec(t, s, `INSERT INTO jobs (id,channel_id,binding_id,kind,chain_id,handoff_depth,system_task,
	      state,quarantine_cause,priority,created_at,updated_at)
	    VALUES (?,?,?,'system',?,0,'rollover_summary','quarantined','policy','normal','t','t')`,
		jobID, testChannelID, testBindingID, testChainID)

	mustReject(t, s, "override audit event with an empty reason",
		`INSERT INTO job_events (id,job_id,seq,kind,actor_type,reason,created_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0781',?,1,'override','human','','t')`, jobID)

	mustReject(t, s, "override audit event with a whitespace-only reason",
		`INSERT INTO job_events (id,job_id,seq,kind,actor_type,reason,created_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0782',?,1,'override','human','   ','t')`, jobID)

	exec(t, s, `INSERT INTO job_events (id,job_id,seq,kind,actor_type,reason,created_at)
	    VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0783',?,1,'override','human','quoted example, reviewed','t')`, jobID)

	mustReject(t, s, "state_change audit event with no destination state",
		`INSERT INTO job_events (id,job_id,seq,kind,actor_type,created_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0784',?,2,'state_change','system','t')`, jobID)

	mustReject(t, s, "duplicate job event sequence",
		`INSERT INTO job_events (id,job_id,seq,kind,to_state,actor_type,created_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0785',?,1,'state_change','queued','system','t')`, jobID)
}

// TestAttemptConstraints covers usage nullability, delivery uniqueness, and
// the terminal/end-time pairing.
func TestAttemptConstraints(t *testing.T) {
	s := testStore(t)
	seed(t, s)
	jobID := "0199f94c-e53e-70e3-9fe4-3e90b0ce0790"
	exec(t, s, `INSERT INTO jobs (id,channel_id,binding_id,kind,chain_id,handoff_depth,system_task,state,priority,created_at,updated_at)
	    VALUES (?,?,?,'system',?,0,'rollover_summary','running','normal','t','t')`,
		jobID, testChannelID, testBindingID, testChainID)

	exec(t, s, `INSERT INTO job_attempts (id,job_id,channel_id,binding_id,attempt_number,config_revision_id,
	      provider,transport,state,delivery_id,started_at)
	    VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0791',?,?,?,1,?,'codex','resumable','running',
	            '0199f94c-e53e-70e3-9fe4-3e90b0ce0792','t')`,
		jobID, testChannelID, testBindingID, testRevID)

	// Usage stays NULL when the provider reported nothing; "unavailable" must
	// never be recorded as zero.
	var in sql.NullInt64
	if err := s.db.QueryRow(`SELECT usage_input_tokens FROM job_attempts
	                         WHERE id='0199f94c-e53e-70e3-9fe4-3e90b0ce0791'`).Scan(&in); err != nil {
		t.Fatal(err)
	}
	if in.Valid {
		t.Errorf("unreported usage was stored as %d, want NULL", in.Int64)
	}

	mustReject(t, s, "duplicate delivery id across attempts",
		`INSERT INTO job_attempts (id,job_id,channel_id,binding_id,attempt_number,config_revision_id,
		   provider,transport,state,delivery_id,started_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0793',?,?,?,2,?,'codex','resumable','running',
		         '0199f94c-e53e-70e3-9fe4-3e90b0ce0792','t')`,
		jobID, testChannelID, testBindingID, testRevID)

	mustReject(t, s, "duplicate attempt number for one job",
		`INSERT INTO job_attempts (id,job_id,channel_id,binding_id,attempt_number,config_revision_id,
		   provider,transport,state,delivery_id,started_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0794',?,?,?,1,?,'codex','resumable','running',
		         '0199f94c-e53e-70e3-9fe4-3e90b0ce0795','t')`,
		jobID, testChannelID, testBindingID, testRevID)

	mustReject(t, s, "terminal attempt with no end time",
		`INSERT INTO job_attempts (id,job_id,channel_id,binding_id,attempt_number,config_revision_id,
		   provider,transport,state,delivery_id,started_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0796',?,?,?,3,?,'codex','resumable','completed',
		         '0199f94c-e53e-70e3-9fe4-3e90b0ce0797','t')`,
		jobID, testChannelID, testBindingID, testRevID)

	mustReject(t, s, "running attempt with an end time",
		`INSERT INTO job_attempts (id,job_id,channel_id,binding_id,attempt_number,config_revision_id,
		   provider,transport,state,delivery_id,started_at,ended_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce0798',?,?,?,4,?,'codex','resumable','running',
		         '0199f94c-e53e-70e3-9fe4-3e90b0ce0799','t','t')`,
		jobID, testChannelID, testBindingID, testRevID)
}

// TestAttemptEventConstraints covers the durable cursor and the withheld-event
// no-payload rule.
func TestAttemptEventConstraints(t *testing.T) {
	s := testStore(t)
	seed(t, s)
	jobID := "0199f94c-e53e-70e3-9fe4-3e90b0ce07a0"
	attemptID := "0199f94c-e53e-70e3-9fe4-3e90b0ce07a1"
	exec(t, s, `INSERT INTO jobs (id,channel_id,binding_id,kind,chain_id,handoff_depth,system_task,state,priority,created_at,updated_at)
	    VALUES (?,?,?,'system',?,0,'rollover_summary','running','normal','t','t')`,
		jobID, testChannelID, testBindingID, testChainID)
	exec(t, s, `INSERT INTO job_attempts (id,job_id,channel_id,binding_id,attempt_number,config_revision_id,
	      provider,transport,state,delivery_id,started_at)
	    VALUES (?,?,?,?,1,?,'codex','resumable','running','0199f94c-e53e-70e3-9fe4-3e90b0ce07a2','t')`,
		attemptID, jobID, testChannelID, testBindingID, testRevID)

	exec(t, s, `INSERT INTO attempt_events (id,attempt_id,seq,kind,cursor,payload_json,created_at)
	    VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce07a3',?,1,'progress',1,'{"d":"hi"}','t')`, attemptID)

	// A withheld event stands in for content that must not be stored.
	mustReject(t, s, "withheld event carrying a payload",
		`INSERT INTO attempt_events (id,attempt_id,seq,kind,cursor,payload_json,created_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce07a4',?,2,'withheld',2,'{"secret":"AKIA..."}','t')`,
		attemptID)

	exec(t, s, `INSERT INTO attempt_events (id,attempt_id,seq,kind,cursor,created_at)
	    VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce07a5',?,2,'withheld',2,'t')`, attemptID)

	// The cursor is globally unique so a reconnecting client cannot receive
	// two different records at the same position.
	mustReject(t, s, "duplicate durable stream cursor",
		`INSERT INTO attempt_events (id,attempt_id,seq,kind,cursor,created_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce07a6',?,3,'progress',2,'t')`, attemptID)

	mustReject(t, s, "duplicate per-attempt sequence",
		`INSERT INTO attempt_events (id,attempt_id,seq,kind,cursor,created_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce07a7',?,2,'progress',3,'t')`, attemptID)
}

// TestForeignKeysAreEnforced proves referential integrity is live, not merely
// declared.
func TestForeignKeysAreEnforced(t *testing.T) {
	s := testStore(t)
	seed(t, s)

	mustReject(t, s, "message in a channel that does not exist",
		`INSERT INTO messages (id,channel_id,seq,kind,origin,author_type,body,chain_id,created_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce07b0','0199f94c-e53e-70e3-9fe4-3e90b0ce07b1',
		         9,'chat','native','human','x',?,'t')`, testChainID)

	mustReject(t, s, "job for a binding that does not exist",
		`INSERT INTO jobs (id,channel_id,binding_id,kind,chain_id,handoff_depth,system_task,state,priority,created_at,updated_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce07b2',?,'0199f94c-e53e-70e3-9fe4-3e90b0ce07b3',
		         'system',?,0,'rollover_summary','completed','normal','t','t')`, testChannelID, testChainID)

	mustReject(t, s, "attempt referencing a config revision that does not exist",
		`INSERT INTO job_attempts (id,job_id,channel_id,binding_id,attempt_number,config_revision_id,
		   provider,transport,state,delivery_id,started_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce07b4','0199f94c-e53e-70e3-9fe4-3e90b0ce07b5',
		         1,'0199f94c-e53e-70e3-9fe4-3e90b0ce07b6','codex','resumable','running',
		         '0199f94c-e53e-70e3-9fe4-3e90b0ce07b7','t')`)
}

// TestDeferredForeignKeysStillFailAtCommit proves the deferred references
// that let a chain and its root message be inserted together are still
// checked — deferral must not become an escape hatch.
func TestDeferredForeignKeysStillFailAtCommit(t *testing.T) {
	s := testStore(t)
	seed(t, s)
	ctx := context.Background()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	// A chain whose root message is never inserted.
	if _, err := tx.Exec(`INSERT INTO chains (id,channel_id,root_message_id,job_count,state,created_at)
	    VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce07c0',?,'0199f94c-e53e-70e3-9fe4-3e90b0ce07c1',0,'active','t')`,
		testChannelID); err != nil {
		tx.Rollback()
		t.Fatalf("deferred insert should not fail immediately: %v", err)
	}
	if err := tx.Commit(); err == nil {
		t.Fatal("commit accepted a dangling deferred reference")
	}

	var n int
	if err := s.db.QueryRow(`SELECT count(*) FROM chains WHERE id='0199f94c-e53e-70e3-9fe4-3e90b0ce07c0'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("the failed transaction left %d chain rows behind", n)
	}
}

// TestSchemaEnumsMatchModel keeps the SQL CHECK constraints and the Go enums
// from drifting apart. A value the model accepts but the database rejects
// would surface as a runtime write failure in production rather than a test
// failure here.
func TestSchemaEnumsMatchModel(t *testing.T) {
	s := testStore(t)
	var ddl string
	if err := s.db.QueryRow(`SELECT group_concat(sql, '\n') FROM sqlite_master
	                         WHERE type='table'`).Scan(&ddl); err != nil {
		t.Fatal(err)
	}

	check := func(name string, values []string) {
		t.Helper()
		for _, v := range values {
			if !strings.Contains(ddl, "'"+v+"'") {
				t.Errorf("%s value %q appears in the Go model but in no schema CHECK", name, v)
			}
		}
	}
	check("job state", asStrings(model.JobStates))
	check("attempt state", asStrings(model.AttemptStates))
	check("worker state", asStrings(model.WorkerStates))
	check("mention resolution", asStrings(model.MentionResolutions))
	check("attempt event kind", asStrings(model.AttemptEventKinds))
	check("job event kind", asStrings(model.JobEventKinds))
	check("dispatch mode", asStrings(model.DispatchModes))
	check("channel lifecycle", asStrings(model.ChannelLifecycles))
	check("author type", asStrings(model.AuthorTypes))
	check("message kind", asStrings(model.MessageKinds))
	check("message origin", asStrings(model.MessageOrigins))
	check("priority", asStrings(model.Priorities))
	check("chain state", asStrings(model.ChainStates))
	check("job kind", asStrings(model.JobKinds))
	check("quarantine cause", asStrings(model.QuarantineCauses))
	check("provider", asStrings(model.Providers))
	check("transport", asStrings(model.Transports))
	check("permission profile", asStrings(model.PermissionProfiles))
	check("confinement label", asStrings(model.ConfinementLabels))
	check("finding confidence", asStrings(model.FindingConfidences))
	check("finding disposition", asStrings(model.FindingDispositions))
}

func asStrings[T ~string](vals []T) []string {
	out := make([]string, 0, len(vals))
	for _, v := range vals {
		out = append(out, string(v))
	}
	return out
}

// TestSchemaRejectsUndeclaredEnumValue confirms the CHECKs actually bite.
func TestSchemaRejectsUndeclaredEnumValue(t *testing.T) {
	s := testStore(t)
	seed(t, s)

	mustReject(t, s, "job state outside the declared enum",
		`INSERT INTO jobs (id,channel_id,binding_id,kind,chain_id,handoff_depth,system_task,state,priority,created_at,updated_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce07d0',?,?,'system',?,0,'rollover_summary','pondering','normal','t','t')`,
		testChannelID, testBindingID, testChainID)

	mustReject(t, s, "provider outside the declared enum",
		`INSERT INTO bindings (id,channel_id,role,provider,executable,worker_state,
		   transport,confinement,enabled,created_at,updated_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce07d1',?,'analyst','gemini','/x','stopped',
		         'warm','provider-policy',1,'t','t')`, testChannelID)

	mustReject(t, s, "an unrestricted permission profile",
		`INSERT INTO binding_config_revisions (id,binding_id,revision,profile,instructions_digest,created_at)
		 VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce07d2',?,7,'unrestricted',?,'t')`,
		testBindingID, testDigest)
}

package store

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/Afterlife8191/veil-public/internal/coordinator/model"
)

// These tests cover the boundaries the store layer exists to make durable: one commit per
// provider turn, agreement between an attempt and its job, binding-owned
// provider sessions and configuration revisions, and channel scoping. Each is
// asserted twice where it can be — once through the store operation, which
// gives an actionable error, and once against direct SQL, which is what the
// exit gate's "no higher layer needs raw SQL to preserve an invariant" means.

const (
	testChannelBID = "0199f94c-e53e-70e3-9fe4-3e90b0ce0690"
	testBindingBID = "0199f94c-e53e-70e3-9fe4-3e90b0ce0691"
	testRevBID     = "0199f94c-e53e-70e3-9fe4-3e90b0ce0692"
	testChainBID   = "0199f94c-e53e-70e3-9fe4-3e90b0ce0693"
	testMessageBID = "0199f94c-e53e-70e3-9fe4-3e90b0ce0694"
	testJobBID     = "0199f94c-e53e-70e3-9fe4-3e90b0ce0695"
	testMentionBID = "0199f94c-e53e-70e3-9fe4-3e90b0ce0696"
)

// seedSecondChannel adds a complete, independent second channel beside seed's.
func seedSecondChannel(t *testing.T, s *Store) {
	t.Helper()
	ctx := context.Background()

	exec(t, s, `INSERT INTO channels (id,name,root,dispatch_mode,lifecycle,
	      max_handoff_depth,max_jobs_per_chain,max_queued_per_binding,
	      max_message_bytes,max_context_bytes,next_seq,created_at,updated_at)
	    VALUES (?,'other','/p/other','manual','active',8,16,100,65536,131072,2,'t','t')`,
		testChannelBID)

	exec(t, s, `INSERT INTO bindings (id,channel_id,role,provider,executable,
	      worker_state,transport,confinement,enabled,created_at,updated_at)
	    VALUES (?,?,'builder','codex','/usr/bin/codex','stopped','resumable','provider-policy',1,'t','t')`,
		testBindingBID, testChannelBID)

	exec(t, s, `INSERT INTO binding_config_revisions
	      (id,binding_id,revision,profile,instructions_digest,created_at,activated_at)
	    VALUES (?,?,1,'workspace',?,'t','t')`, testRevBID, testBindingBID, testDigest)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO chains (id,channel_id,root_message_id,job_count,state,created_at)
	    VALUES (?,?,?,0,'active','t')`, testChainBID, testChannelBID, testMessageBID); err != nil {
		tx.Rollback()
		t.Fatalf("insert chain: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO messages (id,channel_id,seq,kind,origin,author_type,body,chain_id,created_at)
	    VALUES (?,?,1,'chat','native','human','hello',?,'t')`,
		testMessageBID, testChannelBID, testChainBID); err != nil {
		tx.Rollback()
		t.Fatalf("insert message: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO mentions (id,message_id,channel_id,target_role,task,
	      requested_priority,effective_priority,resolution,job_id,created_at)
	    VALUES (?,?,?,'builder','t','normal','normal','resolved',?,'t')`,
		testMentionBID, testMessageBID, testChannelBID, testJobBID); err != nil {
		tx.Rollback()
		t.Fatalf("insert mention: %v", err)
	}
	if _, err := tx.Exec(`INSERT INTO jobs (id,channel_id,binding_id,kind,chain_id,handoff_depth,
	      origin_mention_id,state,priority,queue_seq,created_at,updated_at)
	    VALUES (?,?,?,'mention',?,0,?,'queued','normal',1,'t','t')`,
		testJobBID, testChannelBID, testBindingBID, testChainBID, testMentionBID); err != nil {
		tx.Rollback()
		t.Fatalf("insert job: %v", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatalf("commit second channel: %v", err)
	}
}

// TestCrossChannelRelationshipsAreRefusedBySchema is the direct-SQL half of
// channel scoping. Foreign keys on an id alone prove the parent row exists;
// they do not prove the two rows are in the same channel. Every relationship
// that duplicates channel_id must refuse a mismatched pair.
func TestCrossChannelRelationshipsAreRefusedBySchema(t *testing.T) {
	s := testStore(t)
	seed(t, s)
	seedSecondChannel(t, s)

	const (
		newMessage = "0199f94c-e53e-70e3-9fe4-3e90b0ce06a0"
		newMention = "0199f94c-e53e-70e3-9fe4-3e90b0ce06a1"
		newJob     = "0199f94c-e53e-70e3-9fe4-3e90b0ce06a2"
		newFinding = "0199f94c-e53e-70e3-9fe4-3e90b0ce06a3"
		newChain   = "0199f94c-e53e-70e3-9fe4-3e90b0ce06a4"
	)

	mustReject(t, s, "message on another channel's chain",
		`INSERT INTO messages (id,channel_id,seq,kind,origin,author_type,body,chain_id,created_at)
		 VALUES (?,?,90,'chat','native','human','x',?,'t')`,
		newMessage, testChannelID, testChainBID)

	mustReject(t, s, "message authored by another channel's binding",
		`INSERT INTO messages (id,channel_id,seq,kind,origin,author_type,author_id,body,chain_id,created_at)
		 VALUES (?,?,91,'chat','native','agent',?,'x',?,'t')`,
		newMessage, testChannelID, testBindingBID, testChainID)

	mustReject(t, s, "message replying to another channel's message",
		`INSERT INTO messages (id,channel_id,seq,kind,origin,author_type,body,parent_message_id,chain_id,created_at)
		 VALUES (?,?,92,'chat','native','human','x',?,?,'t')`,
		newMessage, testChannelID, testMessageBID, testChainID)

	mustReject(t, s, "chain rooted in another channel's message",
		`INSERT INTO chains (id,channel_id,root_message_id,job_count,state,created_at)
		 VALUES (?,?,?,0,'active','t')`,
		newChain, testChannelID, testMessageBID)

	// The target role differs from the one seedSecondChannel already attached
	// to that message: colliding on UNIQUE (message_id, target_role) would
	// reject the row for the wrong reason and prove nothing about scoping.
	mustReject(t, s, "mention attached to another channel's message",
		`INSERT INTO mentions (id,message_id,channel_id,target_role,task,
		   requested_priority,effective_priority,resolution,created_at)
		 VALUES (?,?,?,'archivist','t','normal','normal','unknown_role','t')`,
		newMention, testMessageBID, testChannelID)

	mustReject(t, s, "mention pointing at another channel's job",
		`INSERT INTO mentions (id,message_id,channel_id,target_role,task,
		   requested_priority,effective_priority,resolution,job_id,created_at)
		 VALUES (?,?,?,'reviewer','t','normal','normal','resolved',?,'t')`,
		newMention, testMessageID, testChannelID, testJobBID)

	mustReject(t, s, "job dispatched to another channel's binding",
		`INSERT INTO jobs (id,channel_id,binding_id,kind,chain_id,handoff_depth,system_task,
		   state,priority,created_at,updated_at)
		 VALUES (?,?,?,'system',?,0,'rollover_summary','completed','normal','t','t')`,
		newJob, testChannelID, testBindingBID, testChainID)

	mustReject(t, s, "job on another channel's chain",
		`INSERT INTO jobs (id,channel_id,binding_id,kind,chain_id,handoff_depth,system_task,
		   state,priority,created_at,updated_at)
		 VALUES (?,?,?,'system',?,0,'rollover_summary','completed','normal','t','t')`,
		newJob, testChannelID, testBindingID, testChainBID)

	mustReject(t, s, "job created by another channel's mention",
		`INSERT INTO jobs (id,channel_id,binding_id,kind,chain_id,handoff_depth,
		   origin_mention_id,state,priority,created_at,updated_at)
		 VALUES (?,?,?,'mention',?,0,?,'completed','normal','t','t')`,
		newJob, testChannelID, testBindingID, testChainID, testMentionBID)

	mustReject(t, s, "finding citing another channel's message",
		`INSERT INTO findings (id,channel_id,message_id,category,rule,confidence,disposition,created_at)
		 VALUES (?,?,?,'secret','aws-key','high','reject','t')`,
		newFinding, testChannelID, testMessageBID)

	mustReject(t, s, "finding citing another channel's job",
		`INSERT INTO findings (id,channel_id,job_id,category,rule,confidence,disposition,created_at)
		 VALUES (?,?,?,'secret','aws-key','high','quarantine','t')`,
		newFinding, testChannelID, testJobBID)

	// The same shapes inside their own channel must still be accepted, or the
	// constraints above would be proving nothing more than "inserts fail".
	exec(t, s, `INSERT INTO messages (id,channel_id,seq,kind,origin,author_type,author_id,
	      body,parent_message_id,chain_id,created_at)
	    VALUES (?,?,93,'chat','native','agent',?,'x',?,?,'t')`,
		newMessage, testChannelID, testBindingID, testMessageID, testChainID)
	exec(t, s, `INSERT INTO findings (id,channel_id,message_id,category,rule,confidence,disposition,created_at)
	    VALUES (?,?,?,'secret','aws-key','high','reject','t')`,
		newFinding, testChannelID, testMessageID)
}

// seedAttempt inserts a running attempt on the first channel's binding and
// returns its id. Direct SQL, so the schema is what is under test.
func seedAttempt(t *testing.T, s *Store, id string) string {
	t.Helper()
	const jobID = "0199f94c-e53e-70e3-9fe4-3e90b0ce06c0"
	var n int
	if err := s.db.QueryRow(`SELECT count(*) FROM jobs WHERE id = ?`, jobID).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n == 0 {
		exec(t, s, `INSERT INTO jobs (id,channel_id,binding_id,kind,chain_id,handoff_depth,system_task,
		      state,priority,created_at,updated_at)
		    VALUES (?,?,?,'system',?,0,'rollover_summary','running','normal','t','t')`,
			jobID, testChannelID, testBindingID, testChainID)
	}
	exec(t, s, `INSERT INTO job_attempts (id,job_id,channel_id,binding_id,attempt_number,
	      config_revision_id,provider,transport,state,delivery_id,started_at)
	    VALUES (?,?,?,?,(SELECT COALESCE(MAX(attempt_number),0)+1 FROM job_attempts WHERE job_id=?),
	            ?,'codex','resumable','running',?,'t')`,
		id, jobID, testChannelID, testBindingID, jobID, testRevID, id+"-d")
	return id
}

// TestAttemptOwnershipIsRefusedBySchema is the direct-SQL half of the design's
// binding-scoped identity. An application check in StartAttempt is not enough:
// the exit gate says no higher layer may need raw-SQL discipline to
// preserve an invariant, and a mismatched configuration revision would run the
// turn under another binding's role instructions, tools, model, and profile.
func TestAttemptOwnershipIsRefusedBySchema(t *testing.T) {
	s := testStore(t)
	seed(t, s)
	seedSecondChannel(t, s)

	const (
		jobA    = "0199f94c-e53e-70e3-9fe4-3e90b0ce06d0"
		attempt = "0199f94c-e53e-70e3-9fe4-3e90b0ce06d1"
	)
	exec(t, s, `INSERT INTO jobs (id,channel_id,binding_id,kind,chain_id,handoff_depth,system_task,
	      state,priority,created_at,updated_at)
	    VALUES (?,?,?,'system',?,0,'rollover_summary','running','normal','t','t')`,
		jobA, testChannelID, testBindingID, testChainID)

	mustReject(t, s, "attempt running under another binding's configuration revision",
		`INSERT INTO job_attempts (id,job_id,channel_id,binding_id,attempt_number,
		   config_revision_id,provider,transport,state,delivery_id,started_at)
		 VALUES (?,?,?,?,1,?,'codex','resumable','running',?,'t')`,
		attempt, jobA, testChannelID, testBindingID, testRevBID, attempt+"-d")

	mustReject(t, s, "attempt claiming a binding its job does not run on",
		`INSERT INTO job_attempts (id,job_id,channel_id,binding_id,attempt_number,
		   config_revision_id,provider,transport,state,delivery_id,started_at)
		 VALUES (?,?,?,?,1,?,'codex','resumable','running',?,'t')`,
		attempt, jobA, testChannelID, testBindingBID, testRevBID, attempt+"-d")

	mustReject(t, s, "attempt claiming a channel its job is not in",
		`INSERT INTO job_attempts (id,job_id,channel_id,binding_id,attempt_number,
		   config_revision_id,provider,transport,state,delivery_id,started_at)
		 VALUES (?,?,?,?,1,?,'codex','resumable','running',?,'t')`,
		attempt, jobA, testChannelBID, testBindingID, testRevID, attempt+"-d")

	// The matching triple is accepted, so the rejections above are about
	// ownership rather than about the insert shape.
	exec(t, s, `INSERT INTO job_attempts (id,job_id,channel_id,binding_id,attempt_number,
	      config_revision_id,provider,transport,state,delivery_id,started_at)
	    VALUES (?,?,?,?,1,?,'codex','resumable','running',?,'t')`,
		attempt, jobA, testChannelID, testBindingID, testRevID, attempt+"-d")
}

// TestFindingAndTombstoneScopingIsRefusedBySchema covers the two relationships
// Round 1 left unconstrained. Findings and withheld tombstones are security
// records: a cross-channel reference attaches one project's security
// disposition to another project's message or provider turn.
func TestFindingAndTombstoneScopingIsRefusedBySchema(t *testing.T) {
	s := testStore(t)
	seed(t, s)
	seedSecondChannel(t, s)

	const (
		attemptA   = "0199f94c-e53e-70e3-9fe4-3e90b0ce06e0"
		findingA   = "0199f94c-e53e-70e3-9fe4-3e90b0ce06e1"
		newMessage = "0199f94c-e53e-70e3-9fe4-3e90b0ce06e2"
		jobB       = "0199f94c-e53e-70e3-9fe4-3e90b0ce06e3"
		attemptB   = "0199f94c-e53e-70e3-9fe4-3e90b0ce06e4"
	)
	seedAttempt(t, s, attemptA)

	// An attempt in the second channel, to cite from the first.
	exec(t, s, `INSERT INTO jobs (id,channel_id,binding_id,kind,chain_id,handoff_depth,system_task,
	      state,priority,created_at,updated_at)
	    VALUES (?,?,?,'system',?,0,'rollover_summary','running','normal','t','t')`,
		jobB, testChannelBID, testBindingBID, testChainBID)
	exec(t, s, `INSERT INTO job_attempts (id,job_id,channel_id,binding_id,attempt_number,
	      config_revision_id,provider,transport,state,delivery_id,started_at)
	    VALUES (?,?,?,?,1,?,'codex','resumable','running',?,'t')`,
		attemptB, jobB, testChannelBID, testBindingBID, testRevBID, attemptB+"-d")

	mustReject(t, s, "finding citing another channel's attempt",
		`INSERT INTO findings (id,channel_id,attempt_id,category,rule,confidence,disposition,created_at)
		 VALUES (?,?,?,'secret','aws-key','high','withhold','t')`,
		findingA, testChannelID, attemptB)

	// Same shape inside one channel is accepted.
	exec(t, s, `INSERT INTO findings (id,channel_id,attempt_id,category,rule,confidence,disposition,created_at)
	    VALUES (?,?,?,'secret','aws-key','high','withhold','t')`,
		findingA, testChannelID, attemptA)

	mustReject(t, s, "withheld tombstone citing another channel's finding",
		`INSERT INTO messages (id,channel_id,seq,kind,origin,author_type,body,
		   chain_id,withheld_finding_id,created_at)
		 VALUES (?,?,95,'withheld','native','system','',?,?,'t')`,
		newMessage, testChannelBID, testChainBID, findingA)

	exec(t, s, `INSERT INTO messages (id,channel_id,seq,kind,origin,author_type,body,
	      chain_id,withheld_finding_id,created_at)
	    VALUES (?,?,95,'withheld','native','system','',?,?,'t')`,
		newMessage, testChannelID, testChainID, findingA)
}

// TestProviderSessionIsExclusiveToOneBinding covers the design's ownership rule at the
// schema level. Two bindings sharing a provider session would resume one
// channel's conversation under the other's role instructions.
func TestProviderSessionIsExclusiveToOneBinding(t *testing.T) {
	s := testStore(t)
	seed(t, s)
	seedSecondChannel(t, s)

	const session = "019f94ca-e53e-70e3-9fe4-3e90b0ce0685"
	exec(t, s, `UPDATE bindings SET provider_session_id = ? WHERE id = ?`, session, testBindingID)

	mustReject(t, s, "a second binding claiming the same provider session",
		`UPDATE bindings SET provider_session_id = ? WHERE id = ?`, session, testBindingBID)

	// NULL is not a value: any number of bindings may have no session yet.
	exec(t, s, `UPDATE bindings SET provider_session_id = NULL WHERE id = ?`, testBindingBID)

	// Session namespaces are per provider, so the same opaque string under a
	// different provider is a different session.
	exec(t, s, `INSERT INTO bindings (id,channel_id,role,provider,executable,
	      worker_state,transport,confinement,enabled,provider_session_id,created_at,updated_at)
	    VALUES ('0199f94c-e53e-70e3-9fe4-3e90b0ce06b0',?,'reviewer','claude','/usr/bin/claude',
	            'stopped','resumable','provider-policy',1,?,'t','t')`, testChannelID, session)
}

// --- Operation-level boundaries -----------------------------------------

// otherChannel adds a second channel with its own builder binding.
func (f *fixture) otherChannel(t *testing.T) (model.Channel, model.Binding) {
	t.Helper()
	ctx := context.Background()
	ch, _, err := f.s.CreateChannel(ctx, CreateChannelRequest{
		Name: "other", Root: "/p/other", DispatchMode: model.DispatchAuto,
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
	return ch, b
}

func TestAppendMessageRefusesCrossChannelRelationships(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	otherCh, otherBinding := f.otherChannel(t)

	// A mention resolved to another channel's binding.
	_, _, err := f.s.AppendMessage(ctx, AppendMessageRequest{
		ChannelID: f.ch.ID, AuthorType: model.AuthorHuman, Body: "cross",
		Mentions: []MentionRequest{mentionTo(otherBinding, "do it")},
	})
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("cross-channel mention binding: err = %v, want ErrConflict", err)
	}

	// A trigger job from another channel, which would splice one channel's
	// chain onto another channel's message.
	otherRoot, _, err := f.s.AppendMessage(ctx, AppendMessageRequest{
		ChannelID: otherCh.ID, AuthorType: model.AuthorHuman, Body: "work",
		Mentions: []MentionRequest{mentionTo(otherBinding, "implement")},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = f.s.AppendMessage(ctx, AppendMessageRequest{
		ChannelID: f.ch.ID, AuthorType: model.AuthorAgent, AuthorID: f.builder.ID,
		Body: "result", TriggerJobID: otherRoot.Jobs[0].ID,
	})
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("cross-channel trigger job: err = %v, want ErrConflict", err)
	}

	// An agent message claiming another channel's binding as its author.
	_, _, err = f.s.AppendMessage(ctx, AppendMessageRequest{
		ChannelID: f.ch.ID, AuthorType: model.AuthorAgent, AuthorID: otherBinding.ID,
		Body: "result",
	})
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("cross-channel author binding: err = %v, want ErrConflict", err)
	}

	// None of the refusals may consume a sequence number or leave a row.
	ch, err := f.s.Channel(ctx, f.ch.ID)
	if err != nil {
		t.Fatal(err)
	}
	if ch.NextSeq != 1 {
		t.Fatalf("next_seq = %d after three refused appends, want 1", ch.NextSeq)
	}
}

func TestStartAttemptRejectsForeignConfigRevisionAndSession(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	_, otherBinding := f.otherChannel(t)

	otherRev, err := f.s.Binding(ctx, otherBinding.ID)
	if err != nil {
		t.Fatal(err)
	}

	job := f.ownerSay(t, "work", mentionTo(f.builder, "do it")).Jobs[0]
	if _, _, err := claimNext(ctx, f.s, f.builder.ID); err != nil {
		t.Fatal(err)
	}

	// Another binding's configuration revision would run this turn under the
	// wrong role instructions, profile, and model.
	_, _, err = f.s.StartAttempt(ctx, StartAttemptRequest{
		JobID: job.ID, ConfigRevisionID: otherRev.EffectiveConfigRevision,
	})
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("foreign config revision: err = %v, want ErrConflict", err)
	}

	// A session the binding never recorded would resume someone else's
	// conversation.
	_, _, err = f.s.StartAttempt(ctx, StartAttemptRequest{
		JobID: job.ID, ProviderSessionID: "019f94ca-e53e-70e3-9fe4-3e90b0ce0685",
	})
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("foreign provider session: err = %v, want ErrConflict", err)
	}

	// Nothing was recorded by either refusal.
	attempts, err := f.s.Attempts(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(attempts) != 0 {
		t.Fatalf("%d attempts exist after two refusals, want 0", len(attempts))
	}

	// Resuming the binding's own session is what the field is for.
	const session = "019f94ca-e53e-70e3-9fe4-3e90b0ce0686"
	if err := f.s.SetProviderSession(ctx, f.builder.ID, session); err != nil {
		t.Fatal(err)
	}
	if _, _, err := f.s.StartAttempt(ctx, StartAttemptRequest{
		JobID: job.ID, ProviderSessionID: session,
	}); err != nil {
		t.Fatalf("resuming the binding's own session was refused: %v", err)
	}
}

func TestSetProviderSessionRefusesAnotherBindingsSession(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	_, otherBinding := f.otherChannel(t)

	const session = "019f94ca-e53e-70e3-9fe4-3e90b0ce0685"
	if err := f.s.SetProviderSession(ctx, f.builder.ID, session); err != nil {
		t.Fatal(err)
	}
	err := f.s.SetProviderSession(ctx, otherBinding.ID, session)
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("err = %v, want ErrConflict", err)
	}

	b, err := f.s.Binding(ctx, otherBinding.ID)
	if err != nil {
		t.Fatal(err)
	}
	if b.ProviderSessionID != "" {
		t.Fatalf("the refused binding recorded session %q", b.ProviderSessionID)
	}
}

// --- Attempt and job outcome agreement ----------------------------------

// runningAttempt drives a fresh fixture to one acknowledged, running attempt.
func runningAttempt(t *testing.T) (*fixture, model.Job, model.JobAttempt) {
	t.Helper()
	ctx := context.Background()
	f := newFixture(t)
	job := f.ownerSay(t, "work", mentionTo(f.builder, "do it")).Jobs[0]
	if _, _, err := claimNext(ctx, f.s, f.builder.ID); err != nil {
		t.Fatal(err)
	}
	a, _, err := f.s.StartAttempt(ctx, StartAttemptRequest{JobID: job.ID})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.s.AcknowledgeAttempt(ctx, a.ID, model.ProcessIdentity{
		PID: 100, PGID: 100, BootID: "boot-1", StartTicks: 5,
	}); err != nil {
		t.Fatal(err)
	}
	return f, job, a
}

// TestCompleteAttemptOutcomesMustAgree walks the full cross-product of
// terminal attempt states against every job state. Exactly one pairing per
// attempt outcome may commit: a durable audit that says the turn completed and
// the job failed leaves recovery, retry, status, and usage with no
// authoritative answer.
func TestCompleteAttemptOutcomesMustAgree(t *testing.T) {
	ctx := context.Background()

	for _, attemptState := range model.AttemptStates {
		if !attemptState.Terminal() {
			continue
		}
		for _, jobState := range model.JobStates {
			want := model.AttemptJobOutcomes[attemptState]
			name := fmt.Sprintf("%s_%s", attemptState, jobState)

			t.Run(name, func(t *testing.T) {
				f, job, a := runningAttempt(t)
				before, err := f.s.JobEvents(ctx, job.ID)
				if err != nil {
					t.Fatal(err)
				}
				// A successful outcome must carry a result; the other
				// terminal outcomes may legitimately have none.
				var result *AttemptResultMessage
				if attemptState.RequiresResult() {
					result = &AttemptResultMessage{Body: "done"}
				}
				_, _, err = f.s.CompleteAttempt(ctx, CompleteAttemptRequest{
					AttemptID: a.ID, AttemptState: attemptState, JobState: jobState,
					ProviderSessionID: "019f94ca-e53e-70e3-9fe4-3e90b0ce0685",
					Reason:            "outcome cross-product",
					Result:            result,
				})

				if jobState == want {
					if err != nil {
						t.Fatalf("the only legal pairing was refused: %v", err)
					}
					return
				}
				if err == nil {
					t.Fatalf("attempt %s committed alongside job %s", attemptState, jobState)
				}

				// A refused pairing must change nothing at all — not the
				// attempt, not the job, not the binding's session, and not the
				// audit trail.
				gotAttempt, err := f.s.Attempt(ctx, a.ID)
				if err != nil {
					t.Fatal(err)
				}
				if gotAttempt.State != model.AttemptRunning {
					t.Fatalf("attempt state = %s, want it left running", gotAttempt.State)
				}
				if !gotAttempt.EndedAt.IsZero() {
					t.Fatal("a refused completion recorded an end time")
				}
				gotJob, err := f.s.Job(ctx, job.ID)
				if err != nil {
					t.Fatal(err)
				}
				if gotJob.State != model.JobRunning {
					t.Fatalf("job state = %s, want it left running", gotJob.State)
				}
				b, err := f.s.Binding(ctx, f.builder.ID)
				if err != nil {
					t.Fatal(err)
				}
				if b.ProviderSessionID != "" {
					t.Fatalf("a refused completion persisted session %q", b.ProviderSessionID)
				}
				after, err := f.s.JobEvents(ctx, job.ID)
				if err != nil {
					t.Fatal(err)
				}
				if len(after) != len(before) {
					t.Fatalf("a refused completion appended %d audit event(s)",
						len(after)-len(before))
				}
			})
		}
	}
}

// TestSuccessfulCompletionRequiresResultAndSession walks outcome × result ×
// session. A turn that ends `completed` or `completed_with_warning` and
// records nothing is the same unrecoverable state the single commit boundary
// exists to prevent: durably successful, output gone, and the design refuses to
// replay it. An empty first-turn session breaks restart continuity the same
// way.
func TestSuccessfulCompletionRequiresResultAndSession(t *testing.T) {
	ctx := context.Background()

	for _, attemptState := range model.AttemptStates {
		if !attemptState.Terminal() {
			continue
		}
		for _, hasResult := range []bool{false, true} {
			for _, hasSession := range []bool{false, true} {
				name := fmt.Sprintf("%s_result=%v_session=%v", attemptState, hasResult, hasSession)

				t.Run(name, func(t *testing.T) {
					f, job, a := runningAttempt(t)

					var result *AttemptResultMessage
					if hasResult {
						result = &AttemptResultMessage{Body: "done"}
					}
					var session model.ProviderSessionID
					if hasSession {
						session = "019f94ca-e53e-70e3-9fe4-3e90b0ce0685"
					}
					jobState, err := model.JobOutcomeFor(attemptState)
					if err != nil {
						t.Fatal(err)
					}

					_, _, err = f.s.CompleteAttempt(ctx, CompleteAttemptRequest{
						AttemptID: a.ID, AttemptState: attemptState, JobState: jobState,
						ProviderSessionID: session, Result: result,
						Reason: "requirement cross-product",
					})

					// A successful outcome needs both; the rest need neither.
					want := !attemptState.RequiresResult() || (hasResult && hasSession)
					if want && err != nil {
						t.Fatalf("a legal completion was refused: %v", err)
					}
					if !want {
						if err == nil {
							t.Fatalf("%s committed with result=%v session=%v",
								attemptState, hasResult, hasSession)
						}
						// And it changed nothing.
						gotAttempt, aerr := f.s.Attempt(ctx, a.ID)
						if aerr != nil {
							t.Fatal(aerr)
						}
						if gotAttempt.State != model.AttemptRunning {
							t.Fatalf("attempt state = %s, want it left running", gotAttempt.State)
						}
						gotJob, jerr := f.s.Job(ctx, job.ID)
						if jerr != nil {
							t.Fatal(jerr)
						}
						if gotJob.State != model.JobRunning {
							t.Fatalf("job state = %s, want it left running", gotJob.State)
						}
					}
				})
			}
		}
	}
}

// TestSuccessfulCompletionAcceptsAnAlreadyResumedSession is the other half of
// the session requirement: a resumed turn need not re-report the session it is
// already running under, because the binding already owns it.
func TestSuccessfulCompletionAcceptsAnAlreadyResumedSession(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	const session = "019f94ca-e53e-70e3-9fe4-3e90b0ce0685"
	if err := f.s.SetProviderSession(ctx, f.builder.ID, session); err != nil {
		t.Fatal(err)
	}

	job := f.ownerSay(t, "work", mentionTo(f.builder, "do it")).Jobs[0]
	if _, _, err := claimNext(ctx, f.s, f.builder.ID); err != nil {
		t.Fatal(err)
	}
	a, _, err := f.s.StartAttempt(ctx, StartAttemptRequest{
		JobID: job.ID, ProviderSessionID: session,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.s.AcknowledgeAttempt(ctx, a.ID, model.ProcessIdentity{
		PID: 100, PGID: 100, BootID: "boot-1", StartTicks: 5,
	}); err != nil {
		t.Fatal(err)
	}

	if _, _, err := f.s.CompleteAttempt(ctx, CompleteAttemptRequest{
		AttemptID: a.ID, AttemptState: model.AttemptCompleted, JobState: model.JobCompleted,
		Result: &AttemptResultMessage{Body: "done"},
		Reason: "resumed turn reported no new session",
	}); err != nil {
		t.Fatalf("a resumed turn was refused for not re-reporting its session: %v", err)
	}
}

// TestSessionContinuityIsKeyedOnTheAttempt covers the edge the binding-only
// guard missed: "the binding has a session" is not the same question as "the
// binding has the session this turn ran on". A new-session attempt completing
// against a stale binding value would leave the next turn resuming the
// pre-attempt conversation and mixing two tasks' context.
func TestSessionContinuityIsKeyedOnTheAttempt(t *testing.T) {
	ctx := context.Background()

	const (
		oldSession = "019f94ca-e53e-70e3-9fe4-3e90b0ce0685"
		newSession = "019f94ca-e53e-70e3-9fe4-3e90b0ce0686"
	)

	// start drives a fixture to a running attempt, optionally seeding the
	// binding with a session first and optionally resuming it.
	start := func(t *testing.T, seedSession, resume model.ProviderSessionID) (*fixture, model.Job, model.JobAttempt) {
		t.Helper()
		f := newFixture(t)
		if seedSession != "" {
			if err := f.s.SetProviderSession(ctx, f.builder.ID, seedSession); err != nil {
				t.Fatal(err)
			}
		}
		job := f.ownerSay(t, "work", mentionTo(f.builder, "do it")).Jobs[0]
		if _, _, err := claimNext(ctx, f.s, f.builder.ID); err != nil {
			t.Fatal(err)
		}
		a, _, err := f.s.StartAttempt(ctx, StartAttemptRequest{
			JobID: job.ID, ProviderSessionID: resume,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := f.s.AcknowledgeAttempt(ctx, a.ID, model.ProcessIdentity{
			PID: 100, PGID: 100, BootID: "boot-1", StartTicks: 5,
		}); err != nil {
			t.Fatal(err)
		}
		return f, job, a
	}

	complete := func(f *fixture, a model.JobAttempt, session model.ProviderSessionID) error {
		_, _, err := f.s.CompleteAttempt(ctx, CompleteAttemptRequest{
			AttemptID: a.ID, AttemptState: model.AttemptCompleted, JobState: model.JobCompleted,
			ProviderSessionID: session,
			Result:            &AttemptResultMessage{Body: "done"},
			Reason:            "session continuity",
		})
		return err
	}

	t.Run("a new-session attempt may not inherit a stale binding session", func(t *testing.T) {
		// The binding still holds the previous conversation; the attempt
		// started a new one and reports nothing.
		f, job, a := start(t, oldSession, "")

		if err := complete(f, a, ""); !errors.Is(err, ErrConflict) {
			t.Fatalf("err = %v, want ErrConflict: the binding still points at the pre-attempt conversation", err)
		}

		// Nothing moved, and the binding was not quietly left pointing at the
		// old session with a completed turn beside it.
		gotAttempt, err := f.s.Attempt(ctx, a.ID)
		if err != nil {
			t.Fatal(err)
		}
		if gotAttempt.State != model.AttemptRunning {
			t.Fatalf("attempt state = %s, want it left running", gotAttempt.State)
		}
		gotJob, err := f.s.Job(ctx, job.ID)
		if err != nil {
			t.Fatal(err)
		}
		if gotJob.State != model.JobRunning {
			t.Fatalf("job state = %s, want it left running", gotJob.State)
		}
		b, err := f.s.Binding(ctx, f.builder.ID)
		if err != nil {
			t.Fatal(err)
		}
		if b.ProviderSessionID != oldSession {
			t.Fatalf("binding session = %q, want the refusal to have changed nothing", b.ProviderSessionID)
		}

		// Reporting the session it established is what makes it legal.
		if err := complete(f, a, newSession); err != nil {
			t.Fatalf("reporting the new session was refused: %v", err)
		}
		b, err = f.s.Binding(ctx, f.builder.ID)
		if err != nil {
			t.Fatal(err)
		}
		if b.ProviderSessionID != newSession {
			t.Fatalf("binding session = %q, want the new session %q", b.ProviderSessionID, newSession)
		}
	})

	t.Run("a resumed attempt may not inherit a session changed mid-attempt", func(t *testing.T) {
		f, _, a := start(t, oldSession, oldSession)

		// Something reassigned the binding's session while the turn ran.
		if err := f.s.SetProviderSession(ctx, f.builder.ID, newSession); err != nil {
			t.Fatal(err)
		}
		if err := complete(f, a, ""); !errors.Is(err, ErrConflict) {
			t.Fatalf("err = %v, want ErrConflict: the binding no longer holds the resumed session", err)
		}
	})

	t.Run("a resumed attempt may not inherit a cleared session", func(t *testing.T) {
		f, _, a := start(t, oldSession, oldSession)

		// A role-instruction reset clears it.
		if err := f.s.SetProviderSession(ctx, f.builder.ID, ""); err != nil {
			t.Fatal(err)
		}
		if err := complete(f, a, ""); !errors.Is(err, ErrConflict) {
			t.Fatalf("err = %v, want ErrConflict: the binding's session was cleared during the turn", err)
		}
	})

	t.Run("a resumed attempt may omit an unchanged session", func(t *testing.T) {
		f, _, a := start(t, oldSession, oldSession)
		if err := complete(f, a, ""); err != nil {
			t.Fatalf("a resumed turn whose session never changed was refused: %v", err)
		}
	})
}

// TestWithheldResultIsASystemTombstone covers the design. Veil discarded
// the provider's bytes and wrote this record instead, so attributing it to the
// agent would let the audit trail claim the provider said something it did
// not, and hide that a safety gate fired.
func TestWithheldResultIsASystemTombstone(t *testing.T) {
	ctx := context.Background()

	newFinding := func(t *testing.T, f *fixture, channelID model.ID) model.ID {
		t.Helper()
		id := model.NewID()
		if _, err := f.s.db.Exec(`INSERT INTO findings
		    (id,channel_id,category,rule,confidence,disposition,redacted_snippet,created_at)
		    VALUES (?,?,'secret','aws-access-key-id','high','withhold','AKIA…[redacted]','t')`,
			id, channelID); err != nil {
			t.Fatal(err)
		}
		return id
	}

	t.Run("withheld is authored by the system", func(t *testing.T) {
		f, _, a := runningAttempt(t)
		finding := newFinding(t, f, f.ch.ID)

		out, _, err := f.s.CompleteAttempt(ctx, CompleteAttemptRequest{
			AttemptID: a.ID, AttemptState: model.AttemptCompletedWithWarn,
			JobState:          model.JobCompletedWithWarn,
			ProviderSessionID: "019f94ca-e53e-70e3-9fe4-3e90b0ce0685",
			Reason:            "provider output withheld by the secret gate",
			Result: &AttemptResultMessage{
				Kind: model.MessageWithheld, WithheldFindingID: finding,
			},
		})
		if err != nil {
			t.Fatalf("CompleteAttempt: %v", err)
		}
		msg, err := f.s.Message(ctx, out.Message.Message.ID)
		if err != nil {
			t.Fatal(err)
		}
		if msg.AuthorType != model.AuthorSystem {
			t.Fatalf("author type = %s, want system (tombstone)", msg.AuthorType)
		}
		if msg.AuthorID != "" {
			t.Fatalf("a system tombstone claimed binding %s", msg.AuthorID)
		}
		if msg.Body != "" {
			t.Fatal("a withheld tombstone stored a body")
		}
		if msg.WithheldFindingID != finding {
			t.Fatal("the tombstone does not reference its finding")
		}
	})

	t.Run("chat is authored by the agent", func(t *testing.T) {
		f, _, a := runningAttempt(t)
		out, _, err := f.s.CompleteAttempt(ctx, CompleteAttemptRequest{
			AttemptID: a.ID, AttemptState: model.AttemptCompleted, JobState: model.JobCompleted,
			ProviderSessionID: "019f94ca-e53e-70e3-9fe4-3e90b0ce0685",
			Result:            &AttemptResultMessage{Kind: model.MessageChat, Body: "done"},
		})
		if err != nil {
			t.Fatalf("CompleteAttempt: %v", err)
		}
		msg, err := f.s.Message(ctx, out.Message.Message.ID)
		if err != nil {
			t.Fatal(err)
		}
		if msg.AuthorType != model.AuthorAgent || msg.AuthorID != f.builder.ID {
			t.Fatalf("author = %s/%s, want agent/%s", msg.AuthorType, msg.AuthorID, f.builder.ID)
		}
	})

	t.Run("withheld creates no downstream jobs", func(t *testing.T) {
		f, _, a := runningAttempt(t)
		finding := newFinding(t, f, f.ch.ID)

		_, _, err := f.s.CompleteAttempt(ctx, CompleteAttemptRequest{
			AttemptID: a.ID, AttemptState: model.AttemptCompletedWithWarn,
			JobState:          model.JobCompletedWithWarn,
			ProviderSessionID: "019f94ca-e53e-70e3-9fe4-3e90b0ce0685",
			Result: &AttemptResultMessage{
				Kind: model.MessageWithheld, WithheldFindingID: finding,
				Mentions: []MentionRequest{mentionTo(f.reviewer, "review it")},
			},
		})
		if !errors.Is(err, ErrConflict) {
			t.Fatalf("err = %v, want ErrConflict: the design requires a tombstone to create no downstream jobs", err)
		}
	})

	// the design makes the outcome part of the tombstone, not an independent
	// choice: a withheld result recorded as a plain completion drops the one
	// signal telling an owner and the recovery path that a security gate
	// discarded the provider's output. Chat stays legal under either
	// successful outcome, because a non-secret warning can still carry
	// retained text.
	t.Run("outcome and result kind", func(t *testing.T) {
		for _, outcome := range []model.AttemptState{
			model.AttemptCompleted, model.AttemptCompletedWithWarn,
		} {
			for _, kind := range []model.MessageKind{model.MessageChat, model.MessageWithheld} {
				want := kind == model.MessageChat || outcome == model.AttemptCompletedWithWarn

				t.Run(fmt.Sprintf("%s_%s", outcome, kind), func(t *testing.T) {
					f, job, a := runningAttempt(t)
					result := &AttemptResultMessage{Kind: kind, Body: "done"}
					if kind == model.MessageWithheld {
						result.Body = ""
						result.WithheldFindingID = newFinding(t, f, f.ch.ID)
					}
					jobState, err := model.JobOutcomeFor(outcome)
					if err != nil {
						t.Fatal(err)
					}

					_, _, err = f.s.CompleteAttempt(ctx, CompleteAttemptRequest{
						AttemptID: a.ID, AttemptState: outcome, JobState: jobState,
						ProviderSessionID: "019f94ca-e53e-70e3-9fe4-3e90b0ce0685",
						Result:            result,
					})
					if want {
						if err != nil {
							t.Fatalf("a legal outcome/kind pair was refused: %v", err)
						}
						return
					}
					if err == nil {
						t.Fatalf("a %s result committed as %s; the design requires %s",
							kind, outcome, model.AttemptCompletedWithWarn)
					}
					// And the refusal changed nothing.
					gotJob, jerr := f.s.Job(ctx, job.ID)
					if jerr != nil {
						t.Fatal(jerr)
					}
					if gotJob.State != model.JobRunning {
						t.Fatalf("job state = %s, want it left running", gotJob.State)
					}
				})
			}
		}
	})

	t.Run("system_event is not a turn result", func(t *testing.T) {
		f, _, a := runningAttempt(t)
		_, _, err := f.s.CompleteAttempt(ctx, CompleteAttemptRequest{
			AttemptID: a.ID, AttemptState: model.AttemptCompleted, JobState: model.JobCompleted,
			ProviderSessionID: "019f94ca-e53e-70e3-9fe4-3e90b0ce0685",
			Result:            &AttemptResultMessage{Kind: model.MessageSystemEvent, Body: "x"},
		})
		if err == nil {
			t.Fatal("a system_event was accepted as a provider turn result")
		}
	})

	t.Run("a tombstone may not cite another channel's finding", func(t *testing.T) {
		f, _, a := runningAttempt(t)
		other, _ := f.otherChannel(t)
		finding := newFinding(t, f, other.ID)

		_, _, err := f.s.CompleteAttempt(ctx, CompleteAttemptRequest{
			AttemptID: a.ID, AttemptState: model.AttemptCompletedWithWarn,
			JobState:          model.JobCompletedWithWarn,
			ProviderSessionID: "019f94ca-e53e-70e3-9fe4-3e90b0ce0685",
			Result: &AttemptResultMessage{
				Kind: model.MessageWithheld, WithheldFindingID: finding,
			},
		})
		if !errors.Is(err, ErrConflict) {
			t.Fatalf("err = %v, want ErrConflict", err)
		}
	})
}

// --- One commit per provider turn ---------------------------------------

// TestCompleteAttemptCommitsResultInOneTransaction is the store half of
// the design's commit boundary: a finished turn's attempt state, session, usage,
// final message, and downstream job are one transaction or nothing.
func TestCompleteAttemptCommitsResultInOneTransaction(t *testing.T) {
	ctx := context.Background()
	f, job, a := runningAttempt(t)

	const session = "019f94ca-e53e-70e3-9fe4-3e90b0ce0685"
	out, replayed, err := f.s.CompleteAttempt(ctx, CompleteAttemptRequest{
		AttemptID: a.ID, AttemptState: model.AttemptCompleted, JobState: model.JobCompleted,
		ProviderSessionID: session,
		Usage: model.Usage{InputTokens: 10, OutputTokens: 2,
			Available: map[string]bool{"input": true, "output": true}},
		Reason: "structured result validated",
		Result: &AttemptResultMessage{
			Body:     "done; handing over",
			Mentions: []MentionRequest{mentionTo(f.reviewer, "review it")},
		},
		Key: "complete-1",
	})
	if err != nil {
		t.Fatalf("CompleteAttempt: %v", err)
	}
	if replayed {
		t.Fatal("the first call reported a replay")
	}
	if out.Message == nil || len(out.Message.Jobs) != 1 {
		t.Fatal("the turn's result message and downstream job were not returned")
	}

	// Everything the turn produced is durable together.
	if out.Attempt.State != model.AttemptCompleted || out.Attempt.EndedAt.IsZero() {
		t.Fatal("the attempt was not completed")
	}
	gotJob, err := f.s.Job(ctx, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotJob.State != model.JobCompleted {
		t.Fatalf("job state = %s, want completed", gotJob.State)
	}
	b, err := f.s.Binding(ctx, f.builder.ID)
	if err != nil {
		t.Fatal(err)
	}
	if b.ProviderSessionID != session {
		t.Fatalf("binding session = %q, want %q", b.ProviderSessionID, session)
	}

	// Authorship is derived from the attempt, never accepted from the caller.
	msg, err := f.s.Message(ctx, out.Message.Message.ID)
	if err != nil {
		t.Fatal(err)
	}
	if msg.AuthorType != model.AuthorAgent || msg.AuthorID != f.builder.ID {
		t.Fatalf("author = %s/%s, want agent/%s", msg.AuthorType, msg.AuthorID, f.builder.ID)
	}
	if msg.ChainID != job.ChainID {
		t.Fatal("the result message did not inherit the triggering job's chain")
	}
	downstream := out.Message.Jobs[0]
	if downstream.BindingID != f.reviewer.ID {
		t.Fatal("the downstream job went to the wrong binding")
	}
	if downstream.HandoffDepth != job.HandoffDepth+1 {
		t.Fatalf("handoff depth = %d, want %d", downstream.HandoffDepth, job.HandoffDepth+1)
	}

	// Replay returns the original complete result and does no further work.
	// The request is repeated in full: since migration 2 a key presented with
	// different arguments is a reuse, not a retry, so an abbreviated repeat here
	// would be testing the wrong thing.
	again, replayed, err := f.s.CompleteAttempt(ctx, CompleteAttemptRequest{
		AttemptID: a.ID, AttemptState: model.AttemptCompleted, JobState: model.JobCompleted,
		ProviderSessionID: session,
		Usage: model.Usage{InputTokens: 10, OutputTokens: 2,
			Available: map[string]bool{"input": true, "output": true}},
		Reason: "structured result validated",
		Result: &AttemptResultMessage{
			Body:     "done; handing over",
			Mentions: []MentionRequest{mentionTo(f.reviewer, "review it")},
		},
		Key: "complete-1",
	})
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if !replayed {
		t.Fatal("the second call was not reported as a replay")
	}
	if again.Message == nil || again.Message.Message.ID != out.Message.Message.ID {
		t.Fatal("replay returned a different message")
	}
	jobs, err := f.s.ListJobs(ctx, f.ch.ID, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) != 2 {
		t.Fatalf("%d jobs exist after a replayed completion, want 2", len(jobs))
	}
}

// TestCompleteAttemptRollsBackEntirelyOnResultFailure is the failing
// direction. If the result cannot be persisted, the turn must not be recorded
// as finished either: a completed attempt whose output was lost is
// unrecoverable, because the design refuses to replay a provider turn.
func TestCompleteAttemptRollsBackEntirelyOnResultFailure(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name   string
		result func(f *fixture) *AttemptResultMessage
	}{
		{
			// Rejected by the store's agent-urgency clamp.
			name: "escalated agent mention",
			result: func(f *fixture) *AttemptResultMessage {
				m := mentionTo(f.reviewer, "review it")
				m.RequestedPriority = model.PriorityUrgent
				m.EffectivePriority = model.PriorityUrgent
				return &AttemptResultMessage{Body: "done", Mentions: []MentionRequest{m}}
			},
		},
		{
			// Rejected by the channel's message size limit.
			name: "oversized body",
			result: func(f *fixture) *AttemptResultMessage {
				big := make([]byte, f.ch.Limits.MaxMessageBytes+1)
				for i := range big {
					big[i] = 'x'
				}
				return &AttemptResultMessage{Body: string(big)}
			},
		},
		{
			name: "duplicate mention target",
			result: func(f *fixture) *AttemptResultMessage {
				return &AttemptResultMessage{Body: "done", Mentions: []MentionRequest{
					mentionTo(f.reviewer, "review it"),
					mentionTo(f.reviewer, "review it again"),
				}}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f, job, a := runningAttempt(t)
			before, err := f.s.Channel(ctx, f.ch.ID)
			if err != nil {
				t.Fatal(err)
			}

			if _, _, err := f.s.CompleteAttempt(ctx, CompleteAttemptRequest{
				AttemptID: a.ID, AttemptState: model.AttemptCompleted, JobState: model.JobCompleted,
				ProviderSessionID: "019f94ca-e53e-70e3-9fe4-3e90b0ce0685",
				Reason:            "structured result validated",
				Result:            tc.result(f),
				Key:               "complete-rollback",
			}); err == nil {
				t.Fatal("an unpersistable result was accepted")
			}

			gotAttempt, err := f.s.Attempt(ctx, a.ID)
			if err != nil {
				t.Fatal(err)
			}
			if gotAttempt.State != model.AttemptRunning || !gotAttempt.EndedAt.IsZero() {
				t.Fatalf("attempt state = %s (ended %v); the turn was recorded as finished with no result",
					gotAttempt.State, gotAttempt.EndedAt)
			}
			gotJob, err := f.s.Job(ctx, job.ID)
			if err != nil {
				t.Fatal(err)
			}
			if gotJob.State != model.JobRunning {
				t.Fatalf("job state = %s, want it left running", gotJob.State)
			}
			b, err := f.s.Binding(ctx, f.builder.ID)
			if err != nil {
				t.Fatal(err)
			}
			if b.ProviderSessionID != "" {
				t.Fatalf("a rolled-back completion persisted session %q", b.ProviderSessionID)
			}
			after, err := f.s.Channel(ctx, f.ch.ID)
			if err != nil {
				t.Fatal(err)
			}
			if after.NextSeq != before.NextSeq {
				t.Fatalf("next_seq moved %d -> %d; a rolled-back append consumed a sequence",
					before.NextSeq, after.NextSeq)
			}
			jobs, err := f.s.ListJobs(ctx, f.ch.ID, "")
			if err != nil {
				t.Fatal(err)
			}
			if len(jobs) != 1 {
				t.Fatalf("%d jobs exist after a rolled-back completion, want 1", len(jobs))
			}

			// The idempotency key must not have been consumed either: the work
			// never happened, so a corrected retry has to be able to run.
			if _, _, err := f.s.CompleteAttempt(ctx, CompleteAttemptRequest{
				AttemptID: a.ID, AttemptState: model.AttemptCompleted, JobState: model.JobCompleted,
				ProviderSessionID: "019f94ca-e53e-70e3-9fe4-3e90b0ce0685",
				Reason:            "structured result validated",
				Result:            &AttemptResultMessage{Body: "done"},
				Key:               "complete-rollback",
			}); err != nil {
				t.Fatalf("the corrected retry was refused: %v", err)
			}
		})
	}
}

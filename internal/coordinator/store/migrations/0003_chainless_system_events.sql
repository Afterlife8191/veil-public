-- Migration 3: administrative system events belong to no work chain, and the
-- forbidden-handoff resolution is removed.
--
-- Both changes implement Planner rulings of 2026-08-06, raised as the two Class II questions of an earlier review. Migration 1 is
-- frozen, so they arrive here.
--
-- 1. `messages.chain_id` becomes nullable. the design defines a chain by its human
-- root, and the design bounds automatic work within it. A configuration revision,
-- a pause, or a handoff-edge change is caused by no job and roots no work,
-- so minting a chain for one satisfied the old NOT NULL while contradicting
-- what a chain means — every such row was a permanently zero-job chain
-- inflating the table. A system message emitted while executing a job still
-- inherits that job's chain; only the no-causal-job case is chainless, and
-- the new CHECK keeps every non-system message carrying one.
--
-- 2. `forbidden_handoff` leaves the `mentions.resolution` vocabulary. the design
-- resolves a denied agent-to-agent mention as `quarantined_policy` with the
-- refused edge in its detail, because the target is a valid enabled binding
-- and the work is recoverable through the audited owner override in the design. A
-- jobless resolution would delete that recovery path, so no producer can
-- exist — and a value that cannot occur is the drift that caused the
-- contradiction in the first place.
--
-- Both are constraint changes on STRICT tables, which SQLite can only make by
-- rebuilding the table. Two mechanics decide the shape of what follows, and
-- getting either wrong loses data silently:
--
-- * No table is ever RENAMEd. With foreign keys enabled, ALTER TABLE RENAME
-- rewrites every REFERENCES clause in the schema to follow the new name, so
-- renaming `messages` aside would leave `chains`, `mentions`, and `findings`
-- pointing at the temporary table — and dropping it would then either
-- cascade their rows away or dangle. DROP and CREATE rewrite nothing, so
-- every clause still names `messages` and `mentions` throughout.
-- * `mentions.message_id` and `findings.message_id` are ON DELETE CASCADE.
-- Dropping `messages` therefore empties both, and a cascade fires whether or
-- not the constraint is deferred. Their rows are copied out first and put
-- back afterwards.
--
-- `chains` needs neither: its reference to `messages` carries no ON DELETE
-- action, so its rows survive the drop with references that dangle only until
-- the messages are reinserted — which is what DEFERRABLE INITIALLY DEFERRED is
-- for. Foreign keys stay enabled for the whole migration, and the runner's
-- in-transaction `PRAGMA foreign_key_check` is what proves the result.

-- --- copy out the rows a cascade would take -------------------------------
CREATE TABLE mentions_pre0003 AS SELECT * FROM mentions;
CREATE TABLE findings_pre0003 AS SELECT * FROM findings;
CREATE TABLE messages_pre0003 AS SELECT * FROM messages;

-- Dropping `messages` is what empties them, and nothing may touch `findings`
-- between that drop and the recreation: resolving its foreign key needs the
-- parent table to exist, so even a DELETE would fail with "no such table".
DROP TABLE mentions;
DROP TABLE messages;

-- --- messages: chain_id nullable for administrative system events ---------
CREATE TABLE messages (
    id                  TEXT PRIMARY KEY,
    channel_id          TEXT NOT NULL REFERENCES channels (id) ON DELETE CASCADE,
 -- The only channel ordering authority.
    seq                 INTEGER NOT NULL CHECK (seq >= 1),
    kind                TEXT NOT NULL CHECK (kind IN ('chat', 'system_event', 'withheld')),
    origin              TEXT NOT NULL CHECK (origin IN ('native', 'legacy_v1')),
 -- Derived from the operation, never from request data.
    author_type         TEXT NOT NULL CHECK (author_type IN ('human', 'agent', 'system')),
    author_id           TEXT,
    body                TEXT NOT NULL,
    parent_message_id   TEXT,
 -- Absent for a system event caused by no job, and only for that.
    chain_id            TEXT,
 -- Client idempotency key. NULL for coordinator-generated messages; SQLite
 -- treats NULLs as distinct in a UNIQUE index, so many may coexist.
    request_key         TEXT,
    withheld_finding_id TEXT,
    legacy_json         TEXT,
    created_at          TEXT NOT NULL,
    UNIQUE (channel_id, seq),
 -- Makes a retried post return the original result rather than appending
 -- a second message.
    UNIQUE (channel_id, request_key),
 -- Only a system event may be chainless. A human or agent message without a
 -- chain would escape the design's depth and job-count budgets entirely.
    CHECK (author_type = 'system' OR chain_id IS NOT NULL),
 -- An agent message must name the binding that produced it; a system
 -- message must not claim one.
    CHECK (author_type <> 'agent' OR author_id IS NOT NULL),
    CHECK (author_type <> 'system' OR author_id IS NULL),
 -- A withheld tombstone stores no content and must reference its redacted
 -- finding. This is the database-level half of the guarantee that a
 -- high-confidence match never reaches SQLite.
    CHECK (kind <> 'withheld' OR (body = '' AND withheld_finding_id IS NOT NULL)),
    CHECK (kind = 'withheld' OR withheld_finding_id IS NULL),
 -- Inert v1 frontmatter may only ride on an imported record.
    CHECK (origin = 'legacy_v1' OR legacy_json IS NULL),
    UNIQUE (id, channel_id),
 -- A message's chain, its authoring binding, and its parent all belong to
 -- the message's own channel. SQLite uses MATCH SIMPLE semantics, so a NULL
 -- chain, author, or parent satisfies its constraint without a special case.
    FOREIGN KEY (chain_id, channel_id) REFERENCES chains (id, channel_id)
        DEFERRABLE INITIALLY DEFERRED,
    FOREIGN KEY (author_id, channel_id) REFERENCES bindings (id, channel_id)
        DEFERRABLE INITIALLY DEFERRED,
    FOREIGN KEY (parent_message_id, channel_id) REFERENCES messages (id, channel_id)
        DEFERRABLE INITIALLY DEFERRED,
 -- A tombstone's finding is a security record about this channel's own
 -- content. Citing another channel's finding would attach one project's
 -- security disposition to another project's message.
    FOREIGN KEY (withheld_finding_id, channel_id) REFERENCES findings (id, channel_id)
        DEFERRABLE INITIALLY DEFERRED
) STRICT;

CREATE INDEX messages_by_chain ON messages (chain_id);
CREATE INDEX messages_by_channel_created ON messages (channel_id, created_at);

-- Every system message that exists at this version is administrative: the
-- trigger-job path that produces a job-caused system message arrives with the
-- scheduler, so nothing before now could have set one.
INSERT INTO messages (id, channel_id, seq, kind, origin, author_type, author_id, body,
                      parent_message_id, chain_id, request_key, withheld_finding_id,
                      legacy_json, created_at)
SELECT id, channel_id, seq, kind, origin, author_type, author_id, body,
       parent_message_id,
       CASE WHEN author_type = 'system' THEN NULL ELSE chain_id END,
       request_key, withheld_finding_id, legacy_json, created_at
FROM messages_pre0003;

-- --- mentions: forbidden_handoff leaves the vocabulary --------------------
CREATE TABLE mentions (
    id                 TEXT PRIMARY KEY,
    message_id         TEXT NOT NULL,
    channel_id         TEXT NOT NULL REFERENCES channels (id) ON DELETE CASCADE,
    target_role        TEXT NOT NULL,
    task               TEXT NOT NULL,
    requested_priority TEXT NOT NULL CHECK (requested_priority IN ('normal', 'urgent')),
    effective_priority TEXT NOT NULL CHECK (effective_priority IN ('normal', 'urgent')),
    resolution         TEXT NOT NULL CHECK (resolution IN (
                           'resolved', 'unknown_role', 'disabled_binding', 'cross_channel',
                           'self_mention',
                           'quarantined_policy', 'quarantined_limit')),
    resolution_detail  TEXT NOT NULL DEFAULT '',
    job_id             TEXT,
    created_at         TEXT NOT NULL,
 -- the design: "A message may target several roles but may target each role only
 -- once; duplicate targets are rejected rather than multiplied into
 -- duplicate work."
    UNIQUE (message_id, target_role),
 -- Priority may only ever be clamped downward.
    CHECK (NOT (requested_priority = 'normal' AND effective_priority = 'urgent')),
 -- The resolution and the job reference must agree, so an unresolved
 -- mention can never quietly carry work.
    CHECK ((resolution IN ('resolved', 'quarantined_policy', 'quarantined_limit'))
           = (job_id IS NOT NULL)),
    UNIQUE (id, channel_id),
 -- A mention and the job it creates belong to the message's channel.
    FOREIGN KEY (message_id, channel_id) REFERENCES messages (id, channel_id)
        ON DELETE CASCADE,
    FOREIGN KEY (job_id, channel_id) REFERENCES jobs (id, channel_id)
        DEFERRABLE INITIALLY DEFERRED
) STRICT;

CREATE INDEX mentions_by_message ON mentions (message_id);

-- No row can carry the removed value: it never had a producer. A database that
-- somehow holds one fails the new CHECK here rather than being silently
-- rewritten, because a mention whose resolution nobody can explain is not
-- something a migration should decide the meaning of.
INSERT INTO mentions (id, message_id, channel_id, target_role, task, requested_priority,
                      effective_priority, resolution, resolution_detail, job_id, created_at)
SELECT id, message_id, channel_id, target_role, task, requested_priority,
       effective_priority, resolution, resolution_detail, job_id, created_at
FROM mentions_pre0003;

-- --- put the cascaded findings back ---------------------------------------
--
-- Only the ones the cascade took. A finding recorded for a *refused* message
-- has no message to reference, so it survived the drop; reinserting it
-- would collide with itself.
INSERT INTO findings (id, channel_id, message_id, job_id, attempt_id, category, rule,
                      confidence, disposition, location, redacted_snippet, created_at)
SELECT id, channel_id, message_id, job_id, attempt_id, category, rule,
       confidence, disposition, location, redacted_snippet, created_at
FROM findings_pre0003 f
WHERE NOT EXISTS (SELECT 1 FROM findings existing WHERE existing.id = f.id);

DROP TABLE messages_pre0003;
DROP TABLE mentions_pre0003;
DROP TABLE findings_pre0003;

-- --- retire the chains that existed only to root an administrative event ---
--
-- Scoped by emptiness rather than by "was rooted by a system message", so a
-- chain that somehow carries work survives even if its root reference names
-- one. A chain is deleted only when nothing references it at all.
DELETE FROM chains
 WHERE NOT EXISTS (SELECT 1 FROM messages m WHERE m.chain_id = chains.id)
   AND NOT EXISTS (SELECT 1 FROM jobs j WHERE j.chain_id = chains.id);

-- Migration 1: initial Veil v2 coordinator schema.
--
-- Implements the logical schema of docs/the design. Every table is
-- STRICT so a value of the wrong type is rejected by SQLite rather than
-- silently coerced, and every enum column carries a CHECK mirroring the
-- corresponding Go enum in internal/coordinator/model. The duplication is
-- deliberate defense in depth: the Go layer gives actionable errors, and the
-- database guarantees that no code path — including a future one — can store
-- a value the model does not recognize.
--
-- Timestamps are TEXT in a fixed-width UTC layout (see store.formatTime), so
-- they sort lexicographically. They remain informational only: the
-- per-channel integer sequence is the sole channel ordering authority.
--
-- Foreign keys between messages, chains, mentions, jobs, and findings form
-- legal cycles, so those references are DEFERRABLE INITIALLY DEFERRED. That
-- lets one append transaction insert a chain and its root message in either
-- order while still failing the commit if either reference dangles.
--
-- Every relationship that duplicates channel_id is a *composite* foreign key
-- on (child_id, channel_id) rather than on the id alone. A plain reference
-- proves the parent row exists; it does not prove the two rows belong to the
-- same channel. Channel scoping is Phase 1's project-data isolation boundary,
-- so a service or policy bug must not be able to assemble a message,
-- chain, mention, job, or binding relationship that spans two channels. Each
-- parent therefore carries a UNIQUE (id, channel_id) index; id is already the
-- primary key, so the composite index only makes the pair referenceable.

-- counters holds process-wide monotonic tickets. Allocating from a row inside
-- the caller's transaction makes the ticket atomic with the work it labels.
CREATE TABLE counters (
    name  TEXT PRIMARY KEY,
    value INTEGER NOT NULL CHECK (value >= 0)
) STRICT;

INSERT INTO counters (name, value) VALUES
    ('queue_seq', 0),
    ('event_cursor', 0);

-- idempotency_keys lets any mutating operation replay its original result
-- instead of performing the work twice.
CREATE TABLE idempotency_keys (
    operation   TEXT NOT NULL,
    key         TEXT NOT NULL,
    result_json TEXT NOT NULL,
    created_at  TEXT NOT NULL,
    PRIMARY KEY (operation, key)
) STRICT;

CREATE TABLE channels (
    id                     TEXT PRIMARY KEY,
    name                   TEXT NOT NULL UNIQUE,
 -- Phase 1 permits one channel per root and one root per channel.
    root                   TEXT NOT NULL UNIQUE,
    dispatch_mode          TEXT NOT NULL CHECK (dispatch_mode IN ('auto', 'manual')),
    lifecycle              TEXT NOT NULL CHECK (lifecycle IN ('active', 'paused')),
    max_handoff_depth      INTEGER NOT NULL CHECK (max_handoff_depth > 0),
    max_jobs_per_chain     INTEGER NOT NULL CHECK (max_jobs_per_chain > 0),
    max_queued_per_binding INTEGER NOT NULL CHECK (max_queued_per_binding > 0),
    max_message_bytes      INTEGER NOT NULL CHECK (max_message_bytes > 0),
    max_context_bytes      INTEGER NOT NULL CHECK (max_context_bytes > 0),
 -- Zero means the optional budget is not configured.
    hourly_turn_budget     INTEGER NOT NULL DEFAULT 0 CHECK (hourly_turn_budget >= 0),
    hourly_token_budget    INTEGER NOT NULL DEFAULT 0 CHECK (hourly_token_budget >= 0),
    next_seq               INTEGER NOT NULL CHECK (next_seq >= 1),
    created_at             TEXT NOT NULL,
    updated_at             TEXT NOT NULL
) STRICT;

CREATE TABLE bindings (
    id                           TEXT PRIMARY KEY,
    channel_id                   TEXT NOT NULL REFERENCES channels (id) ON DELETE CASCADE,
    role                         TEXT NOT NULL,
    provider                     TEXT NOT NULL CHECK (provider IN ('claude', 'codex')),
    executable                   TEXT NOT NULL CHECK (length(executable) > 0),
    effective_config_revision_id TEXT REFERENCES binding_config_revisions (id) DEFERRABLE INITIALLY DEFERRED,
    pending_config_revision_id   TEXT REFERENCES binding_config_revisions (id) DEFERRABLE INITIALLY DEFERRED,
 -- Opaque and exclusively owned by this binding. NULL means no
 -- session exists yet or it was explicitly reset.
    provider_session_id          TEXT,
    worker_state                 TEXT NOT NULL CHECK (worker_state IN (
                                     'stopped', 'starting', 'warm_idle', 'running',
                                     'failed', 'idle_evicted', 'interrupted', 'blocked')),
    transport                    TEXT NOT NULL CHECK (transport IN ('warm', 'resumable')),
    confinement                  TEXT NOT NULL CHECK (confinement IN ('os-enforced', 'provider-policy')),
    enabled                      INTEGER NOT NULL CHECK (enabled IN (0, 1)),
    created_at                   TEXT NOT NULL,
    updated_at                   TEXT NOT NULL,
 -- Referenceable by every channel-scoped composite foreign key below.
    UNIQUE (id, channel_id)
) STRICT;

-- the design: a provider session is opaque and exclusively owned by one binding.
-- Two bindings sharing a session would resume one channel's conversation
-- under another channel's role instructions, so the exclusivity is a storage
-- constraint rather than a convention any caller could break.
CREATE UNIQUE INDEX bindings_one_session_per_provider
    ON bindings (provider, provider_session_id) WHERE provider_session_id IS NOT NULL;

-- the design: at most one enabled binding for a role in a channel, which is what
-- makes @role deterministic. Disabled rows are kept for history, so the
-- uniqueness is partial rather than a plain UNIQUE (channel_id, role).
CREATE UNIQUE INDEX bindings_one_enabled_per_role
    ON bindings (channel_id, role) WHERE enabled = 1;

CREATE INDEX bindings_by_channel ON bindings (channel_id);

CREATE TABLE binding_config_revisions (
    id                    TEXT PRIMARY KEY,
    binding_id            TEXT NOT NULL REFERENCES bindings (id) ON DELETE CASCADE,
 -- Monotonic per binding, starting at 1.
    revision              INTEGER NOT NULL CHECK (revision >= 1),
 -- Opaque provider-defined strings, syntax-validated in Go.
 -- NULL means unset: the provider CLI's own default, and no flag is
 -- added to the argument array.
    model                 TEXT,
    effort                TEXT,
    profile               TEXT NOT NULL CHECK (profile IN ('observe', 'workspace', 'custom')),
    tools_json            TEXT NOT NULL DEFAULT '',
    mcp_json              TEXT NOT NULL DEFAULT '',
    instructions_snapshot TEXT NOT NULL DEFAULT '',
    instructions_digest   TEXT NOT NULL CHECK (length(instructions_digest) = 64),
    instructions_source   TEXT NOT NULL DEFAULT '',
 -- Set only by a role-instruction change. Model and effort changes never
 -- reset the session (the design, recorded spike evidence).
    resets_session        INTEGER NOT NULL DEFAULT 0 CHECK (resets_session IN (0, 1)),
    created_at            TEXT NOT NULL,
    activated_at          TEXT,
    superseded_at         TEXT,
    UNIQUE (binding_id, revision),
 -- Referenceable by job_attempts, so an attempt cannot run under another
 -- binding's configuration.
    UNIQUE (id, binding_id),
 -- A revision either activates or is superseded before activating; it can
 -- never be both.
    CHECK (activated_at IS NULL OR superseded_at IS NULL)
) STRICT;

-- the design: "If another change arrives while a revision is pending, it creates a
-- newer immutable pending revision and visibly supersedes the older one; only
-- the newest activates." This index makes more than one live pending revision
-- per binding impossible rather than merely discouraged.
CREATE UNIQUE INDEX binding_config_revisions_one_pending
    ON binding_config_revisions (binding_id)
    WHERE activated_at IS NULL AND superseded_at IS NULL;

CREATE TABLE handoff_rules (
    id         TEXT PRIMARY KEY,
    channel_id TEXT NOT NULL REFERENCES channels (id) ON DELETE CASCADE,
    from_role  TEXT NOT NULL,
    to_role    TEXT NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE (channel_id, from_role, to_role)
) STRICT;

CREATE TABLE chains (
    id              TEXT PRIMARY KEY,
    channel_id      TEXT NOT NULL REFERENCES channels (id) ON DELETE CASCADE,
 -- The human message that minted this chain. Deferred because messages
 -- reference chains in turn.
    root_message_id TEXT NOT NULL,
    job_count       INTEGER NOT NULL DEFAULT 0 CHECK (job_count >= 0),
    state           TEXT NOT NULL CHECK (state IN ('active', 'exhausted')),
    created_at      TEXT NOT NULL,
    UNIQUE (id, channel_id),
 -- A chain's root message must live in the chain's own channel.
    FOREIGN KEY (root_message_id, channel_id) REFERENCES messages (id, channel_id)
        DEFERRABLE INITIALLY DEFERRED
) STRICT;

CREATE INDEX chains_by_channel ON chains (channel_id);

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
    chain_id            TEXT NOT NULL,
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
 -- author or parent satisfies its constraint without a special case.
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
                           'self_mention', 'forbidden_handoff',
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

CREATE TABLE jobs (
    id                TEXT PRIMARY KEY,
    channel_id        TEXT NOT NULL REFERENCES channels (id) ON DELETE CASCADE,
    binding_id        TEXT NOT NULL,
    kind              TEXT NOT NULL CHECK (kind IN ('mention', 'system')),
    chain_id          TEXT NOT NULL,
    handoff_depth     INTEGER NOT NULL CHECK (handoff_depth >= 0),
 -- UNIQUE makes mention-to-job creation exactly once.
    origin_mention_id TEXT UNIQUE,
    state             TEXT NOT NULL CHECK (state IN (
                          'awaiting_approval', 'queued', 'rejected', 'starting', 'running',
                          'completed', 'completed_with_warning', 'blocked', 'cancelled',
                          'failed', 'interrupted', 'quarantined')),
    quarantine_cause  TEXT CHECK (quarantine_cause IN ('policy', 'limit')),
    priority          TEXT NOT NULL CHECK (priority IN ('normal', 'urgent')),
 -- Monotonic ticket allocated on every entry into queued, so retry does
 -- not jump an old job ahead of newer work.
    queue_seq         INTEGER,
    created_at        TEXT NOT NULL,
    updated_at        TEXT NOT NULL,
 -- A quarantined job always has a cause; nothing else may carry one,
 -- because the cause is what decides whether an owner may release it.
    CHECK ((state = 'quarantined') = (quarantine_cause IS NOT NULL)),
 -- A mention job names its mention; a system job is coordinator work and
 -- must not claim one.
    CHECK ((kind = 'mention') = (origin_mention_id IS NOT NULL)),
 -- A queued job must hold a queue ticket, or it could not be ordered.
    CHECK (state <> 'queued' OR queue_seq IS NOT NULL),
    UNIQUE (id, channel_id),
 -- Referenceable by job_attempts, which carries both so one composite key
 -- ties an attempt to its job's channel and binding at once.
    UNIQUE (id, channel_id, binding_id),
 -- A job runs on a binding, under a chain, from a mention — all three in
 -- the job's own channel. The binding reference is immediate so a
 -- cross-channel dispatch is refused at the insert rather than at commit.
    FOREIGN KEY (binding_id, channel_id) REFERENCES bindings (id, channel_id),
    FOREIGN KEY (chain_id, channel_id) REFERENCES chains (id, channel_id)
        DEFERRABLE INITIALLY DEFERRED,
    FOREIGN KEY (origin_mention_id, channel_id) REFERENCES mentions (id, channel_id)
        DEFERRABLE INITIALLY DEFERRED
) STRICT;

-- the design: "Only one job may be starting or running for a binding." Enforced
-- here rather than by a scheduler read-then-write, so two racing workers
-- cannot both win (acceptance scenarios 5 and 16).
CREATE UNIQUE INDEX jobs_one_active_per_binding
    ON jobs (binding_id) WHERE state IN ('starting', 'running');

-- Queue selection order: urgent before normal, FIFO by ticket within a
-- priority.
CREATE INDEX jobs_queue
    ON jobs (binding_id, priority, queue_seq) WHERE state = 'queued';

CREATE INDEX jobs_by_chain ON jobs (chain_id);
CREATE INDEX jobs_by_channel_state ON jobs (channel_id, state);

CREATE TABLE job_events (
    id          TEXT PRIMARY KEY,
    job_id      TEXT NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    seq         INTEGER NOT NULL CHECK (seq >= 1),
    kind        TEXT NOT NULL CHECK (kind IN (
                    'state_change', 'override', 'config_revision', 'note')),
    from_state  TEXT,
    to_state    TEXT,
    actor_type  TEXT NOT NULL CHECK (actor_type IN ('human', 'agent', 'system')),
    actor_id    TEXT,
    reason      TEXT NOT NULL DEFAULT '',
    detail_json TEXT NOT NULL DEFAULT '',
    created_at  TEXT NOT NULL,
    UNIQUE (job_id, seq),
    CHECK (kind <> 'state_change' OR to_state IS NOT NULL),
 -- Acceptance scenario 24: an override is only auditable with a reason.
    CHECK (kind <> 'override' OR length(trim(reason)) > 0)
) STRICT;

CREATE TABLE job_attempts (
    id                  TEXT PRIMARY KEY,
    job_id              TEXT NOT NULL,
 -- Duplicated from the attempt's job so the ownership below is expressible
 -- as a foreign key. Neither may disagree with the job: the composite key
 -- to jobs (id, channel_id, binding_id) is what proves it.
    channel_id          TEXT NOT NULL,
    binding_id          TEXT NOT NULL,
    attempt_number      INTEGER NOT NULL CHECK (attempt_number >= 1),
 -- The immutable configuration this attempt runs under, recorded at start
 -- so a mid-attempt change cannot make it observe a partial configuration
 -- (acceptance scenario 25).
    config_revision_id  TEXT NOT NULL,
    provider            TEXT NOT NULL CHECK (provider IN ('claude', 'codex')),
    provider_version    TEXT NOT NULL DEFAULT '',
    transport           TEXT NOT NULL CHECK (transport IN ('warm', 'resumable')),
    state               TEXT NOT NULL CHECK (state IN (
                            'starting', 'running', 'completed', 'completed_with_warning',
                            'blocked', 'cancelled', 'failed', 'interrupted')),
    provider_session_id TEXT,
 -- Stable per-prompt identity that makes duplicate delivery detectable.
    delivery_id         TEXT NOT NULL UNIQUE,
 -- Restart identity evidence. All of boot_id, pid_start_ticks, and
 -- process group must match before Veil signals anything.
    pid                 INTEGER,
    pgid                INTEGER,
    boot_id             TEXT,
    pid_start_ticks     INTEGER,
    process_executable  TEXT,
 -- Usage columns are nullable on purpose: a metric the provider did not
 -- report stays NULL rather than being recorded as zero, which would
 -- silently understate usage.
    usage_input_tokens        INTEGER,
    usage_output_tokens       INTEGER,
    usage_cache_create_tokens INTEGER,
    usage_cache_read_tokens   INTEGER,
    diagnostics_json    TEXT NOT NULL DEFAULT '',
    started_at          TEXT NOT NULL,
    ended_at            TEXT,
    UNIQUE (job_id, attempt_number),
 -- Referenceable by findings, so a finding cannot cite an attempt from
 -- another channel.
    UNIQUE (id, channel_id),
 -- A terminal attempt must have an end time, or elapsed-time and budget
 -- accounting would be silently wrong.
    CHECK ((state IN ('starting', 'running')) = (ended_at IS NULL)),
 -- The attempt's job, channel, and binding are one fact, not three
 -- independently supplied ones.
    FOREIGN KEY (job_id, channel_id, binding_id)
        REFERENCES jobs (id, channel_id, binding_id) ON DELETE CASCADE,
 -- the design: the configuration revision belongs to the same binding. Without
 -- this the schema would accept an attempt on binding A running under
 -- binding B's role instructions, tools, model, and permission profile —
 -- an application check alone is what the exit gate refuses to rely on.
    FOREIGN KEY (config_revision_id, binding_id)
        REFERENCES binding_config_revisions (id, binding_id)
) STRICT;

CREATE INDEX job_attempts_by_job ON job_attempts (job_id, attempt_number);

CREATE TABLE attempt_events (
    id                  TEXT PRIMARY KEY,
    attempt_id          TEXT NOT NULL REFERENCES job_attempts (id) ON DELETE CASCADE,
 -- Per-attempt sequence, independent of channel message ordering.
    seq                 INTEGER NOT NULL CHECK (seq >= 1),
    kind                TEXT NOT NULL CHECK (kind IN (
                            'start', 'progress', 'tool', 'permission', 'usage',
                            'warning', 'result', 'failure', 'withheld', 'gap', 'unknown')),
 -- Durable, globally monotonic stream cursor. Clients reconnect on this
 -- rather than on timestamps or provider ordering.
    cursor              INTEGER NOT NULL UNIQUE CHECK (cursor >= 1),
    provider_event_type TEXT NOT NULL DEFAULT '',
    payload_json        TEXT NOT NULL DEFAULT '',
    created_at          TEXT NOT NULL,
    UNIQUE (attempt_id, seq),
 -- A withheld event stands in for content that must not be stored, so it
 -- carries no payload at all.
    CHECK (kind <> 'withheld' OR payload_json = '')
) STRICT;

CREATE TABLE findings (
    id               TEXT PRIMARY KEY,
    channel_id       TEXT NOT NULL REFERENCES channels (id) ON DELETE CASCADE,
 -- Channel-scoped, so a finding cannot cite evidence from another channel.
 -- The delete action is CASCADE rather than SET NULL because a composite
 -- SET NULL would try to NULL the NOT NULL channel_id and fail the delete
 -- outright. Phase 1 never deletes an individual message or job — history
 -- is append-only and a channel delete already cascades findings — so the
 -- two actions are indistinguishable in practice.
    message_id       TEXT,
    job_id           TEXT,
    attempt_id       TEXT,
    category         TEXT NOT NULL CHECK (length(category) > 0),
    rule             TEXT NOT NULL CHECK (length(rule) > 0),
    confidence       TEXT NOT NULL CHECK (confidence IN ('high', 'medium', 'low')),
 -- Rule metadata selects the disposition explicitly; severity alone never
 -- chooses a destructive action.
    disposition      TEXT NOT NULL CHECK (disposition IN ('reject', 'withhold', 'quarantine')),
    location         TEXT NOT NULL DEFAULT '',
 -- Redacted evidence only. Reconstructing the match here is the single
 -- failure this table exists to prevent.
    redacted_snippet TEXT NOT NULL DEFAULT '',
    created_at       TEXT NOT NULL,
 -- Referenceable by a withheld message's tombstone reference.
    UNIQUE (id, channel_id),
    FOREIGN KEY (message_id, channel_id) REFERENCES messages (id, channel_id)
        ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    FOREIGN KEY (job_id, channel_id) REFERENCES jobs (id, channel_id)
        ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    FOREIGN KEY (attempt_id, channel_id) REFERENCES job_attempts (id, channel_id)
        ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED
) STRICT;

CREATE INDEX findings_by_channel ON findings (channel_id, created_at);

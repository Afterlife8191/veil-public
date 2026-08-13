-- Migration 4: a system job names the coordinator work it performs.
--
-- the design says "Coordinator maintenance such as a rollover summary creates an
-- explicit system job". Until now `kind = 'system'` was the whole of that
-- explicitness, which is enough only while exactly one kind of coordinator work
-- exists. The scheduler has to decide what to *do* with a claimed system job,
-- and inferring "system therefore rollover" would be a rule held nowhere,
-- correct only by coincidence, and wrong the first time the design's owner-requested
-- rollover is joined by anything else.
--
-- The constraint is written as a column CHECK rather than a table CHECK because
-- SQLite can add one in ALTER TABLE ADD COLUMN, and a column CHECK may
-- reference other columns of the same row. That matters here: `jobs` is the
-- parent of `job_attempts`, `job_events`, `mentions`, and `findings`, so the
-- rebuild a table constraint would require is the most expensive and
-- cascade-prone shape of migration this schema has (see migration 3 for what
-- that costs). The pairing is enforced in the database either way, which is the
-- property that matters — a standing theme of earlier reviews is that an invariant
-- must be unreachable, not merely unviolated by current callers.
--
-- It mirrors the existing origin_mention_id pairing exactly: a mention job
-- names its mention and no task, a system job names its task and no mention.

-- SQLite does not re-validate existing rows when a CHECK arrives with a new
-- column, so a system job predating this migration would sit in a state the
-- constraint forbids and fail on its next UPDATE — every state transition —
-- rather than here. No producer of system jobs has ever existed, so this
-- asserts that rather than assuming it: a non-zero count violates the CHECK,
-- the migration aborts, and the backup taken before it is left untouched.
CREATE TABLE system_task_precondition_0004 (ok INTEGER NOT NULL CHECK (ok = 0)) STRICT;
INSERT INTO system_task_precondition_0004 (ok) SELECT COUNT(*) FROM jobs WHERE kind = 'system';
DROP TABLE system_task_precondition_0004;

ALTER TABLE jobs ADD COLUMN system_task TEXT
    CHECK ((kind = 'system') = (system_task IS NOT NULL)
           AND (system_task IS NULL OR system_task IN ('rollover_summary')));

-- The scheduler asks one question of this column repeatedly: is there queued
-- coordinator work for this binding. Indexing the pair keeps that off a scan of
-- every job the channel has ever had.
CREATE INDEX jobs_system_task ON jobs (binding_id, system_task) WHERE system_task IS NOT NULL;

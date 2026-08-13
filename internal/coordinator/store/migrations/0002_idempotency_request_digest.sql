-- Migration 2: bind every replay record to the request that produced it.
--
-- Migration 1 recorded a result per (operation, key) and replayed it without
-- looking at what the second request asked for. A client that reused a key for
-- a different request was therefore answered with an unrelated earlier result
-- and had no way to tell — it looked exactly like a successful retry. Each
-- handler was left to compare whichever fields it happened to know about, which
-- is a rule that has to be remembered once per mutating route and is wrong the
-- moment one of them forgets.
--
-- The digest is a SHA-256 over the operation's own request record, so the
-- comparison is total: every field that reached the store participates, and a
-- route added later inherits the check rather than having to implement it.
--
-- Rows written before this migration carry '' — digest unknown, not digest of
-- an empty request. They are replayed without comparison, because refusing
-- them would break in-flight client retries at upgrade time to protect against
-- a reuse that has already either happened or not. New rows always carry a full
-- 64-hex-character digest; the CHECK admits only those two states so a
-- truncated or mis-encoded digest is a write failure rather than a comparison
-- that silently never matches.
--
-- This is the first migration to run against databases that already exist on
-- developer machines, which is why migration 1 is now frozen: every later
-- schema change is a new numbered migration (the project journal).
ALTER TABLE idempotency_keys
    ADD COLUMN request_digest TEXT NOT NULL DEFAULT ''
        CHECK (length(request_digest) IN (0, 64));

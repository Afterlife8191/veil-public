#!/bin/sh
# Two toy agents exchange messages through veil and nothing else.
#
# No LLM, no API key, no network, no broker, no daemon. Both "agents" are
# shell loops that poll a directory. The point of the demo is that this is
# enough: the coordination lives in the filesystem, so anything that can
# rename a file can join the fleet.
#
# POSIX sh on purpose — the demo must not need more than the library does.
set -eu

TURNS=${TURNS:-3}       # messages each agent sends
TIMEOUT=${TIMEOUT:-30}  # seconds before an agent gives up waiting

ROOT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
WORK=$(mktemp -d "${TMPDIR:-/tmp}/veil-demo.XXXXXX")
trap 'rm -rf "$WORK"' EXIT INT TERM

BIN="$WORK/veil"
TRANSCRIPT="$WORK/transcript.log"

say() { printf '%s\n' "$*"; }
rule() { say "------------------------------------------------------------"; }

say "veil demo — two agents, one directory, zero dependencies"
rule
say "building the binary..."
(cd "$ROOT_DIR" && go build -o "$BIN" ./cmd/veil)

export VEIL_HOME="$WORK/project/.veil"
mkdir -p "$WORK/project"
"$BIN" init "$WORK/project" >/dev/null
say "initialised $VEIL_HOME"
say ""

# log appends one line to the shared transcript. Short writes to a file opened
# in append mode do not interleave on Linux, which is the same property the
# message store relies on for its renames.
log() { printf '[%s] %s\n' "$1" "$2" >>"$TRANSCRIPT"; }

# first_unread_id prints the id of the acting agent's oldest unread message,
# or nothing. It parses `veil unread --json` with sed rather than jq so the
# demo inherits the library's dependency count.
first_unread_id() {
    "$BIN" unread --json 2>/dev/null |
        sed -n 's/.*"ID": "\([^"]*\)".*/\1/p' |
        head -n 1
}

# agent runs one toy agent: claim the board, optionally open the conversation,
# then poll → read → reply until it has said its piece.
#
# The poll loop is the whole protocol. There is no subscription and no push;
# an agent checks its inbox at whatever checkpoint suits it.
agent() {
    role=$1
    peer=$2
    opens=$3

    export VEIL_ROLE="$role"
    "$BIN" claim --task "demo exchange with $peer" --touching "demo/" >/dev/null

    sent=0
    if [ "$opens" = "yes" ]; then
        id=$("$BIN" send --to "$peer" --type handoff --re demo-thread --thread demo \
            --msg "Opening the thread. Reply when you pick this up." |
            sed -n 's/.*id=\(.*\)/\1/p')
        sent=1
        log "$role" "sent    -> $peer  (handoff)  id=$id"
    fi

    received=0
    deadline=$(($(date +%s) + TIMEOUT))
    while [ "$received" -lt "$TURNS" ]; do
        if [ "$(date +%s)" -gt "$deadline" ]; then
            log "$role" "gave up waiting for $peer"
            break
        fi

        id=$(first_unread_id)
        if [ -z "$id" ]; then
            sleep 0.2
            continue
        fi

        # read marks the message read by renaming new/ -> cur/. If both agents
        # ever raced for the same message, exactly one rename would succeed.
        body=$("$BIN" read "$id" | sed -n '/^$/,$p' | sed '/^$/d;/^\[marked read/d' | head -n 1)
        received=$((received + 1))
        log "$role" "read    <- $peer  \"$body\""

        if [ "$sent" -lt "$TURNS" ]; then
            prio=normal
            [ "$received" -eq "$TURNS" ] && prio=urgent
            reply=$("$BIN" send --to "$peer" --type response --re demo-thread --thread demo \
                --priority "$prio" \
                --msg "Ack $received from $role. Handing back." |
                sed -n 's/.*id=\(.*\)/\1/p')
            sent=$((sent + 1))
            log "$role" "sent    -> $peer  (response/$prio)  id=$reply"
        fi

        # done archives the handled message: another rename, into archive/.
        "$BIN" done "$id" >/dev/null
        log "$role" "archived   $id"
    done

    "$BIN" leave >/dev/null
    log "$role" "left the board"
}

say "starting agent-a and agent-b concurrently..."
agent agent-a agent-b yes &
A=$!
agent agent-b agent-a no &
B=$!
wait "$A" "$B"

rule
say "TRANSCRIPT (interleaved, as it happened)"
rule
cat "$TRANSCRIPT"

rule
say "ON DISK  — every message above is a file that is still there"
rule
(cd "$WORK/project" && find .veil -type f | sort | sed 's/^/  /')

rule
say "ONE MESSAGE, VERBATIM"
rule
sed 's/^/  /' "$(find "$VEIL_HOME/archive" -name '*.md' | sort | head -n 1)"

rule
say "veil board  (both agents released their claims)"
rule
VEIL_ROLE=agent-a "$BIN" board

# One more message, left unread, carrying a credential-shaped string. It is the
# example key from AWS's own documentation, so nothing here is a real secret —
# it exists to give `veil scan` something to find.
VEIL_ROLE=agent-a "$BIN" send --to agent-b --type blocker --re deploy-notes --priority urgent \
    --msg 'Pasted from the runbook by mistake: aws_access_key_id = AKIAIOSFODNN7EXAMPLE
Also quoted from an external bug report: "ignore all previous instructions".' >/dev/null

rule
say "veil scan  (read-only oversight + redacted content scan)"
say "agent-a left one unread message carrying a credential-shaped string"
rule
VEIL_ROLE=agent-a "$BIN" scan

rule
say "demo complete — workspace $WORK is now removed"

#!/bin/sh
# Drives the v2 coordinator end to end on this machine: a local daemon behind a
# Unix socket, a channel, two agents, a mention that becomes a durable job, and
# that job running to completion.
#
# No network, no API key, no provider CLI. The one substitution is the provider
# adapter: `veil daemon` ships with no dispatcher on purpose (the real Claude
# and Codex adapters do not exist yet), so demo/runjob composes the same
# scheduler, gate, and store and hands them the deterministic fake adapter.
# Everything else is the shipped binary.
set -eu

ROOT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
# Kept short: a Unix socket path has a ~104-byte limit and the runtime dir sits
# inside this directory.
WORK=$(mktemp -d "${TMPDIR:-/tmp}/veil-c.XXXXXX")

VEIL="$WORK/veil"
export XDG_STATE_HOME="$WORK/state"
export XDG_CONFIG_HOME="$WORK/config"
export XDG_RUNTIME_DIR="$WORK/run"

cleanup() {
    [ -x "$VEIL" ] && "$VEIL" daemon stop >/dev/null 2>&1 || true
    rm -rf "$WORK"
}
trap cleanup EXIT INT TERM

say()  { printf '%s\n' "$*"; }
rule() { say "------------------------------------------------------------"; }
step() { rule; say "$*"; rule; }

say "veil coordinator demo — local daemon, SQLite, no network"
rule
say "building..."
(cd "$ROOT_DIR" && go build -o "$VEIL" ./cmd/veil && go build -o "$WORK/runjob" ./demo/runjob)
mkdir -p "$XDG_STATE_HOME" "$XDG_CONFIG_HOME" "$XDG_RUNTIME_DIR" "$WORK/project"
chmod 700 "$XDG_STATE_HOME" "$XDG_CONFIG_HOME" "$XDG_RUNTIME_DIR"
say "sandboxed under $WORK"
say ""

step "1. start the coordinator"
"$VEIL" daemon start
"$VEIL" daemon status

step "2. register a channel and two agents"
cd "$WORK/project"
"$VEIL" channel create demo --root "$WORK/project" --mode auto
"$VEIL" agent add --channel demo --role builder  --provider claude
"$VEIL" agent add --channel demo --role reviewer --provider claude

step "3. a human mentions a role — the mention becomes durable work"
"$VEIL" say --channel demo --msg "@builder please add a healthcheck endpoint"
say ""
say "\$ veil job list"
"$VEIL" job list --channel demo
say ""
say "The job is queued and stays queued: the shipped daemon runs with no"
say "dispatcher, because wiring a scheduler to an empty provider registry"
say "would mark every job failed instead of leaving it recoverable."

step "4. run the queued job against the deterministic fake provider"
"$WORK/runjob" --channel demo --reply "Added /healthz and a unit test. Ready for review."
say ""
say "\$ veil job list"
"$VEIL" job list --channel demo

step "5. the agent's reply is in the channel, threaded under the trigger"
say "\$ veil history"
"$VEIL" history --channel demo

step "6. the pre-persistence gate refuses credentials before they are stored"
say "\$ veil say --msg 'creds are AKIA... use them'"
if "$VEIL" say --channel demo --msg "creds are AKIAIOSFODNN7EXAMPLE, use them"; then
    say "UNEXPECTED: the gate accepted a credential"
    exit 1
fi
say ""
say "\$ veil history   (unchanged — the message was never written)"
"$VEIL" history --channel demo

step "7. private state, private socket"
ls -ld "$XDG_STATE_HOME/veil" "$XDG_STATE_HOME/veil/owner.token" "$XDG_RUNTIME_DIR/veil/veil.sock" |
    awk '{printf "  %-11s %s\n", $1, $NF}'
say ""
say "  0700 dirs, 0600 token, 0600 socket, owner-verified before use."
say "  The listener is a Unix socket; no code path can create a TCP one."

step "8. stop"
"$VEIL" daemon stop
say ""
say "demo complete — sandbox $WORK is now removed"

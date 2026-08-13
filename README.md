# Veil

Local coordination for fleets of AI agents, in two generations that ship in one
binary. **v1** is a file-based message store: agent sessions coordinate through
a shared directory, and exactly-once delivery comes from `rename(2)` rather than
from a broker. **v2** is a coordinator that closes the loop v1 left open — v1
makes a handoff durable but still needs a human to wake the receiving agent, so
v2 adds a local daemon, SQLite state, named channels, and a job lifecycle that
dispatches a mention to a persistent provider session and posts the reply back.

v2 is a deliberate replacement of v1's product model, not a layer on top of it.
The coordinator imports none of the v1 library; the two share exactly one
package, the [`detect/`](detect/) rule engine that scans for credentials and
prompt injection. That replacement was a trade, and it is worth being blunt
about the direction: v1 is stdlib-only, daemonless, and readable at rest with
`cat`. v2 is none of those things. It adds a long-lived process, a database,
XDG-scoped private state, and one dependency. It buys automatic dispatch.

**Status: public edition of a private project in active use.** v1 is complete.
v2 runs everything below on this machine today, with one gap stated plainly:
the real Claude and Codex provider adapters are not written yet, so `veil
daemon` ships with no dispatcher and queued jobs stay queued until an adapter
exists. The scheduler that runs them is finished and proven against a
deterministic fake — [`make demo-coordinator`](demo/coordinator-demo.sh) drives
a job to completion through it. Nothing here is aspirational; if it is in this
README, it runs in this repository.

## Dependencies

The file-based core — [`veil/`](veil/), [`detect/`](detect/), and the v1 CLI —
is **stdlib-only**, and `make core-deps` fails the build if that ever stops
being true. The coordinator adds exactly one direct dependency,
`modernc.org/sqlite`, a pure-Go SQLite driver chosen so the build stays
cgo-free. That is the whole dependency list.

## Quickstart

```sh
make demo              # v1: two toy agents exchange messages through files
make demo-coordinator  # v2: local daemon, a channel, a mention, a job that runs
```

Both are offline: no LLM, no API key, no network, no provider CLI. Each builds
what it needs, works in a temporary directory, and cleans up after itself.

```sh
make build                      # -> ./bin/veil
export PATH="$PWD/bin:$PATH"
veil                            # every command and flag
```

---

# v1 — the file store

```sh
veil init                       # create .veil/ in this project
export VEIL_ROLE=builder        # who am I

veil send --to reviewer --type review --re feat/parser \
          --msg "Ready for review; see the branch."
veil unread                     # fast: lists only unread mail
veil read <id>                  # print a message, mark it read
veil done <id>                  # archive a handled message

veil claim --task "parser rewrite" --touching "internal/parse/*"
veil board                      # who's active, what they're touching
veil leave

veil export --since 2026-07     # committable audit bundle
veil scan                       # read-only oversight + content scan
```

### Layout

```
.veil/
  inbox/<box>/new/           unread
  inbox/<box>/cur/           read, in progress
  archive/<YYYY-MM>/         handled
  board/<agent>.json         one file per agent
  BOARD.md                   generated human render
```

A *box* is any name matching `^[a-z0-9][a-z0-9-]{0,63}$`. There is no registry:
sending to a name creates its box. An agent listens on its role box plus its
own instance box, so `VEIL_ROLE=builder VEIL_AGENT=builder-2` reads both
`builder/` and `builder-2/` — shared work and directed work in one inbox.

The new/cur split is why checking for mail is cheap. `veil unread` reads one
directory; it never walks history, however large the archive gets.

### One message

```
.veil/inbox/reviewer/new/20260814-041531-fevm_builder_review_feat-parser.md
                         └── timestamp ──┘└rand┘ └from┘ └type┘ └── slug ──┘
```

```markdown
---
from: builder
to: reviewer
type: review
re: feat/parser
priority: urgent
thread: parser-rewrite
created: 2026-08-14T04:15:31
---

Ready for review; see the branch.
```

The filename sorts chronologically, so listing a directory is already ordering
by time, and the id (the filename minus `.md`) is addressable by any unique
prefix. Frontmatter parsing is strict about its fences and tolerant about
everything else: a file whose fences do not match is treated as empty metadata
and all body, so a hand-edited line can never truncate a message into silence.

### Atomicity

No lockfiles, no daemon. Three filesystem primitives do the work, each chosen
because the kernel already makes it atomic:

| Operation | Primitive | Guarantee |
|---|---|---|
| `send` | write temp file in the destination directory, then `link(2)` | Create-exclusive. `link` fails with `EEXIST` rather than overwriting, so a colliding id is detected instead of losing a message. Send retries with a fresh random suffix. |
| `read` | `rename(2)` from `new/` to `cur/` | Exactly one reader wins. Two agents polling the same shared box cannot both claim a message; the loser gets `ENOENT` and is told the message was handled elsewhere. |
| `done` | `rename(2)` into `archive/<YYYY-MM>/` | Same-filesystem move, so a handled message is never briefly absent. |
| board write | write temp file, then `rename(2)` over the target | A reader sees the old row or the new one, never a half-written one. |

The claim board avoids locking by construction rather than by protocol: each
agent owns exactly one file, `board/<agent>.json`, so concurrent writers never
touch the same path. It is advisory. Veil tells you another agent claimed
`internal/parse/*`; it does not stop you, because a tool that can trap a
message or block a session is worse than the collision it prevents.

Every name that becomes a path component — sender, recipient, agent, role — is
validated against that one charset before use, which keeps a crafted
`$VEIL_ROLE` from reading or writing outside `.veil/`.

Reads tolerate concurrent mutation throughout: a file that moves
`new` → `cur` → `archive` mid-listing is skipped, not fatal. Listings are
eventually consistent snapshots, and nothing enforcing is built on one.

---

# v2 — the coordinator

```sh
veil daemon start                                    # local daemon, Unix socket
veil channel create demo --root . --mode auto
veil agent add --channel demo --role builder --provider claude
veil say --channel demo --msg "@builder add a healthcheck"
veil job list                                        # the mention became a job
veil history                                         # the ordered conversation
veil daemon stop
```

A **channel** is a coordination namespace bound to one project root. Roles are
scoped to their channel, so `@builder` in one project cannot target the builder
in another. A **mention** resolves to a role binding and creates a durable
**job**; the scheduler claims it, drives one provider turn, and commits the
result as an agent message threaded under the trigger.

### Shape

```
CLI ──unix socket──▶ httpapi ──▶ service ──▶ store ──▶ SQLite
                                    │
                                    ├──▶ policy   (mention routing, content gate)
                                    └──▶ scheduler ──▶ provider adapter
```

| Package | Role |
|---|---|
| `model` | Identifiers, enums, immutable records, and every legal lifecycle transition. Imports nothing higher, so no layer can invent a state with ad hoc SQL. |
| `store` | SQLite persistence and the transactional operations. Every invariant that matters is enforced inside a transaction or by a schema constraint. |
| `policy` | Mention resolution, handoff rules, and the pre-persistence content gate. |
| `service` | The use cases. Takes validated arguments, returns records or typed errors; never sees a request, header, or flag. |
| `httpapi` | Transport and authorization classes over the socket. |
| `scheduler` | Claims queued work, drives one turn per binding, commits what it produced. |
| `provider` | The adapter contract, plus a deterministic fake. Provider event formats are translated inside adapters and never leak upward. |
| `daemon` | Process lifecycle: lock, socket, token bootstrap, graceful shutdown. |
| `auth`, `paths`, `client` | Owner token, XDG resolution, and the client every UI reaches the coordinator through. |

### Concurrency and durability

The scheduler owns no invariant. One active job per binding, priority and FIFO
order, pause, budget, and approval are all decided inside a store transaction,
because a rule enforced by the scheduler would be a rule that two schedulers
could break. Claiming a job is a compare-and-set guarded by a one-active-job
index, so two runners racing the same queued job start it at most once — a
property the tests assert directly by racing goroutines at it.

Restart safety is the other half. A coordinator that dies mid-turn cannot know
whether the child ran, so the job becomes `interrupted` rather than being
silently retried; work that stays queued survives, and work wrongly marked
failed does not.

### Security posture

Phase 1's trust boundary is the Unix user, and the design says so rather than
implying more:

- The listener is a Unix socket. There is no configurable address and no code
  path that could create a TCP one.
- State lives in XDG directories at `0700`, the owner token and database at
  `0600`, verified for real ownership and mode before use — symlinks rejected,
  not followed.
- Every request carrying project data requires the owner bearer token, which
  the daemon generates at bootstrap and the CLI reads back from disk. Rotation
  cancels streams established under a superseded token.
- The **pre-persistence gate** scans a message before it is written. A
  credential is refused and never reaches SQLite, its WAL, the logs, or an
  export. `make demo-coordinator` shows this: the message is rejected and the
  channel history is unchanged.

What it does **not** claim: it cannot defend against a malicious or
prompt-injected process running as the same Unix user, and it does not attempt
exactly-once execution of arbitrary agent side effects.

### The dispatcher gap

`veil daemon` constructs the service with **no dispatcher**, deliberately. The
real Claude and Codex adapters are unwritten, and a scheduler wired to an empty
provider registry would claim every queued job, fail to resolve an adapter, and
record it failed — worse than not starting one, because queued work survives
until the adapters arrive and failed work does not.

So the demo substitutes exactly one component. [`demo/runjob`](demo/runjob)
composes the shipped scheduler, gate, and store, and hands them the
deterministic fake adapter that the coordinator's own tests run against. Every
other piece in that demo is the shipped binary.

---

## Repository layout

```
veil/                  v1 library — store, board, export, scan, message format
detect/                shared detector — rules, matcher, entropy, redaction
internal/coordinator/  v2 coordinator (see the table above)
cmd/veil/              the CLI, both surfaces
demo/                  demo.sh (v1), coordinator-demo.sh + runjob (v2)
```

`veil/` and `detect/` are importable; the coordinator is `internal/` because it
is an application, not a stable API.

## `veil scan` and the detector

`veil scan` is a read-only oversight pass across every v1 box: unread and
in-progress counts, urgent mail, boxes with mail but no live session, and a
content scan for credential shapes and prompt-injection markers. It is
detective, not preventive — it never blocks a send or marks anything read. The
same rule table drives v2's gate, which *is* preventive; the rules carry no
disposition of their own precisely so that one severity cannot mean "report" in
one caller and "reject" in the other.

Findings never repeat what they found. A match is reported as its first four
and last two characters (`AKIA…LE`), fully masked below nine characters, and a
test proves the property rather than trusting the redactor: it takes the source
texts a finding came from and checks that no run of nine or more characters
from them survives into it.

### A note for secret scanners

Testing a credential detector requires credential-shaped strings, so this
repository contains some on purpose. All of them are synthetic: the AWS key is
`AKIAIOSFODNN7EXAMPLE`, the example from AWS's own documentation; the GitHub
and Slack tokens are sequential filler of the correct shape; and the
private-key strings are bare PEM headers with no key material and no closing
fence. There are no real credentials here.

[`.gitleaks.toml`](.gitleaks.toml) allowlists exactly those values, so a stock
scan is clean:

```sh
make secrets          # gitleaks over the working tree and the full history
make secrets-canary   # proves the allowlist is not blanket suppression
```

The second target is the one that makes the first trustworthy. An allowlist
nobody tests is an allowlist that quietly stops working, so `secrets-canary`
plants freshly generated, real-shaped credentials into the very files the
allowlist covers and fails unless every one is still reported. The allowlist is
written as exact-value regexes rather than path or rule exclusions for the same
reason.

## Tests

```sh
make test    # go test ./...
make race    # go test -race ./...
make check   # fmt, vet, core-deps, tests, race, then both demos
```

No test needs a network, a credential, or a provider CLI. That is a project
rule, not a coincidence: the coordinator is tested against fake adapters and
sanitized fixtures throughout, which is why the whole suite runs offline.

The suite covers concurrency directly rather than by inspection — goroutines
race to read one v1 message and exactly one must win; runners race one queued
job and exactly one must start it — and the detector is pinned by
characterization goldens so a refactor that changes its output byte-for-byte
fails loudly instead of quietly.

## License

MIT — see [`LICENSE`](LICENSE).

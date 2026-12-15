# Instructions for AI agents and contributors

Build, test and PR rules are in [CONTRIBUTING.md](CONTRIBUTING.md); this file
adds only what it does not cover. Lifecycle design: [docs/lifecycle.md](docs/lifecycle.md).

## Project constraints

- Standard library only, no cgo, no new dependencies. The module must build
  with `CGO_ENABLED=0` for every target in `scripts/ci.sh`.
- Go version is the one in `go.mod` (`go 1.26`); do not use newer language or
  library features.
- Public API is the packages `ubusio` and `blobmsg`. It is pre-1.0, but
  `make apidiff` (`scripts/apidiff.sh [ref]`) compares the exported API with
  a released tag (default `v0.1.2`) and fails on any removed or changed item;
  only additions are accepted. Keep new code unexported unless it must be API.
- Do not copy code, comments or tests from libubus, libubox or ubusd
  (see CONTRIBUTING.md).

## Layout

| Directory | Purpose |
|---|---|
| root (package `ubusio`) | Client and server library |
| `blobmsg/` | Public blobmsg encoding and decoding |
| `internal/blob/` | Low-level blob attribute format |
| `internal/fakeubusd/` | In-process `ubusd` stand-in for unit tests |
| `compat/` | Tests and benchmarks against real `ubusd` and libubus, includes C code |
| `scripts/` | `ci.sh`, `apidiff.sh`, `size.sh` |
| `docs/` | Design, compatibility and benchmark notes |

Rules:

- One file per subject (`call.go`, `lookup.go`, `events.go`, `subscriber.go`,
  `monitor.go`, ...). Add code to the file that owns the subject; create a
  file only for a new subject.
- Dependencies point down only:
  features (call, lookup, objects, events, subscriber, monitor, fd) ->
  registration lifecycle (ops, restore, reconnect, lifecycle) ->
  session (session in conn.go, outbox, recv*) ->
  wire (proto, fd_unix/fd_other, write_*).
  Wire code must not know about `Conn` or sessions.
- Platform-specific code goes into files with `_unix`, `_linux` or `_other`
  suffixes (`fd_unix.go`, `recv_linux.go`, `write_other.go`), not into
  runtime checks.
- Context-aware sync primitives (`ctxMutex`, `rwSem`, `changeSignal`) live in
  `sem.go`. Reuse them; do not hand-roll another "close a channel on change"
  or a context-bounded lock.
- Test hooks: add new hook points to the existing `testHooks` seam (type in
  `lifecycle.go`, held in the options). Never add test-only branches elsewhere.
- Dated benchmark records in `docs/` (`benchmarks-*.md`) are kept as they are.

## Tests

- Name a test file after the behaviour or subject it covers (`shutdown_test.go`,
  `close_test.go`, `registration_test.go`, `restore_test.go`,
  `session_test.go`). Never name by history: no `lifecycle2_test.go`,
  `*_fix_test.go`, `review*_test.go`, `regress_test.go`, `smallfix_test.go`.
  A regression test goes into the file of its subject.
- Shared helpers go into `helpers_test.go`.
- Tests that need unix go into `<subject>_unix_test.go` with `//go:build unix`
  (the `_unix` suffix alone is not a build constraint); portable tests of the
  same subject stay in `<subject>_test.go`.
- Unit tests run against `internal/fakeubusd`. Behaviour that depends on the
  real `ubusd` goes into the compat tests (`compat_*_test.go`, build tag
  `compat`), run by `make compat` against private `ubusd` instances of each
  OpenWrt release (details in [compat/README.md](compat/README.md)).
- Run tests with the race detector: `make race` (`go test -race -count=1 ./...`).
  `make ci` is the full gate.
- When moving tests between files, the sorted list of test names must stay
  the same: compare `go test -list '.*' . | sort` before and after, and for
  each GOOS that `scripts/ci.sh` checks compare the sorted
  `func Test|Benchmark|Fuzz|Example` names from the files in
  `GOOS=$os go list -f '{{.TestGoFiles}}' .`.

## Concurrency invariants

Authoritative text: the comments in `lifecycle.go` and `ops.go`, and
[docs/lifecycle.md](docs/lifecycle.md).

- Every wait under `regSem` or a registration's operation lock is bounded by
  a context.
- Lock order, from `lifecycle.go`: `regSem` -> operation lock of a
  registration -> `recon.mu` -> `Conn.mu` -> `reg.mu` ->
  (`Object.pmu` | `orderedQueue.mu`) -> `workerPool.mu` -> `tracker.mu`.
  `session.mu` may be taken under `Conn.mu` and nothing is locked under it.
  Under `request.mu` only the descriptor tracker, a leaf, is locked.
  No network I/O under `Conn.mu`.
- `Close` and `Shutdown` never wait for user handlers longer than their own
  context allows; library goroutines (`spawn`) must not run user code.
- A registration change at `ubusd` is owned by the library: once started it
  runs under the connection's context; the caller's context bounds only the
  caller's wait.

## Naming and comments

- Names of functions, methods, variables and fields say what they do or hold.
  Predicates are `isXxx`/`hasXxx` (`isClosed`, `isDead`). If a name needs a
  comment to be understood, rename instead of commenting.
- A function called with a mutex already held gets the suffix `Locked`
  (`closeLocked`, `startLocked`, `broadcastLocked`). Never write comments
  such as "must be called under mu" or "l.mu held".
- The meaning of a returned `bool` is carried by a named result
  (`(isRemoved bool)`, `(accept bool)`), not by a comment.
- An absent value is a pointer and `nil` (`sess *session`), not a zero
  struct with an "empty when..." comment. This applies where the zero
  value is a legitimate real value (`0`, `false`, a zero struct, a string that
  can legitimately be empty). If an empty string cannot be a real value (key,
  IP, error code), `""` means "none" without a pointer or a comment; do not
  rework existing such fields for the sake of this rule.
- Comments explain only non-obvious logic: race protection, operation
  ordering, working around someone else's bug, a non-obvious "why". Do not
  write comments that retell what a function does or what a field holds.
  Exported identifiers still get godoc comments describing the contract; that
  is API documentation, not retelling.
- When briefing a subagent that writes code, include these rules and check
  them when reviewing its commits.

## Commits

- Conventional Commits, as in `git log`: `fix:`, `docs:`, `build:`, `ci:`,
  `refactor:`, `test:`; imperative subject, lowercase after the prefix.
- No AI attribution: no `Co-Authored-By` trailer for AI tools and no
  "Generated with ..." lines in commits or PR descriptions.

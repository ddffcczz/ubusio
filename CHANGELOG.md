# Changelog

## Unreleased

### Fixed

- `blobmsg.Encode`, `Marshal`, `AppendValue` and `Decode` no longer recurse
  or loop without bound on a value that refers to itself (through struct
  pointers, recursive map and slice types or a pointer to itself); they
  return `ErrTooDeep`. `Encode` now applies the nesting limit
  `DefaultMaxDepth`, which `Marshal` already enforced, and a chain of more
  than `DefaultMaxDepth` pointers is rejected as too deep.
- `Table.Map`, `MapLastWins`, `Array.Slice`, `blobmsg.Decode` and
  `blobmsg.Encode` build a field path only for an error. Before, they built
  it for every field, so a message of a few hundred kilobytes with long
  names over many fields made them allocate gigabytes. Error texts are
  unchanged.
- `blobmsg.Decode` no longer allocates the whole destination slice before
  decoding its elements: an array whose elements do not fit a large element
  type fails without that allocation. A decoded slice may now have a
  capacity above its length.

## v0.3.0 (2026-12-15)

Raises the minimum Go version to 1.26 and moves the timing-heavy tests to
`testing/synctest` ([#3](https://github.com/ddffcczz/ubusio/pull/3),
[#5](https://github.com/ddffcczz/ubusio/pull/5)). No change of the exported
API against v0.2.3 and v0.2.2, and no intended change of behaviour.

### Changed

- The module now requires Go 1.26 (was 1.23). Go 1.23 has had no security
  fixes since August 2025; 1.26 is the oldest supported release. A module
  that depends on ubusio v0.3.0 must declare `go 1.26` or later, and builds
  pinned with `GOTOOLCHAIN=local` need a Go 1.26 or newer host toolchain.
  Binaries are still cross-compiled with `CGO_ENABLED=0` for the same
  targets.
- The library uses Go 1.25 and 1.26 standard library idioms
  (`sync.WaitGroup.Go`, `errors.AsType`, range over int, `slices`,
  `reflect.TypeFor`, `sync.OnceFunc`, `strings.SplitSeq`).
- Internally, a session runs over any `net.Conn`. Features specific to unix
  sockets (descriptor passing, the non-blocking write attempt, batched
  receive) are used when the connection is a unix socket. `Dial` is
  unchanged.

### Tests and CI

- Reconnect, backoff, timeout, restore and shutdown tests run in
  `testing/synctest` over an in-memory transport, in virtual time.
  `go test -count=1 .` takes about 25 s instead of about 80 s. No test was
  removed. Most tests that needed a unix socket now also run on other
  platforms.
- Inside synctest bubbles, tests wait for the bubble to settle instead of
  polling.
- CI runs the race tests on the `go.mod` version and on `stable`.

### Contributors

Many thanks again to [@ppiitt123](https://github.com/ppiitt123) for this release as well: the move to Go 1.26 together with code that uses it, the in-memory transport and the migration of the timing-heavy tests to `testing/synctest` ([#3](https://github.com/ddffcczz/ubusio/pull/3), [#5](https://github.com/ddffcczz/ubusio/pull/5)), following the review, fixes and test reorganisation of [#1](https://github.com/ddffcczz/ubusio/pull/1) in v0.2.3. These changes make the test suite faster and more deterministic.

Contributions: [#1](https://github.com/ddffcczz/ubusio/pull/1), [#3](https://github.com/ddffcczz/ubusio/pull/3), [#5](https://github.com/ddffcczz/ubusio/pull/5)

## v0.2.3 (2026-12-15)

Correctness fixes found in an external code review, with regression tests,
and the tests regrouped by subject ([#1](https://github.com/ddffcczz/ubusio/pull/1)).
No change of the exported API against v0.2.2. The module still requires Go 1.23.

### Changed (behaviour differs from v0.2.2)

- A call whose session ends between the lookup and the invocation fails with
  `ErrConnectionLost` instead of `StatusNotFound`.
- A repeated `Subscribe` or `Watch` of a known path, made while the connection
  is being re-established, waits for the session (bounded by the request
  timeout) instead of returning nil at once. After `Conn.Close` it returns an
  error.
- `OnSubscribers(false)` also fires when the connection is lost, and
  `OnSubscribers(true)` fires again once ubusd reports subscribers to the
  restored object. `HasSubscribers` is false while the object is not
  registered on a live connection.
- With `WithLazyConnect`, a request that stops waiting no longer aborts the
  connection attempt. The attempt goes on in the background, bounded like a
  reconnect attempt (`DefaultRequestTimeout` under `WithRequestTimeout(0)`).
- A watched path whose subscription fails when its object appears is retried
  as set by `WithRestoreRetry` and listed in `RestoreStatus` (kind
  `subscription`) until it succeeds or is given up.

### Fixed

- Lookup and invoke of one call could run on different sessions, and the id
  cache was not tied to a session. After a reconnect to a restarted ubusd, a
  call to an existing object could fail with `not found`.
- A recursive field type (`type Tree []Tree`) made `checkFieldType` overflow
  the stack.
- `WithReconnect(nil)` shared by concurrent `Dial` calls was a data race.
- With `WithLazyConnect`, the first request restored registrations on its own
  goroutine and could return long after its deadline.
- Removing an object left its calls in the shared worker queue, so calls to
  other objects could get `StatusNoMemory`.
- Requests rejected before sending (for example `ErrMessageTooLarge`) kept
  their sequence numbers. After 65536 of them, every request failed.
- An attribute too long to encode was dropped from the message instead of
  failing with `ErrMessageTooLarge`. An overlong path made `Objects` list
  every object.
- With `LastWins`, nested structs of duplicate keys were merged, and a type
  error in an earlier occurrence blocked a valid last one. Only the last
  occurrence is decoded now.
- `Encode(nil)` panicked. It now returns `ErrTypeMismatch`.
- String-keyed maps and non-byte slices of any element type (`map[string]int32`,
  `[]int16`, named types, arrays) were rejected by `Marshal` although the
  documentation promised them.

### Contributors

Special thanks to [@ppiitt123](https://github.com/ppiitt123) for the first external contribution to ubusio, including a thorough code review, important correctness fixes, regression tests, and improvements to the test organization.

Contribution: [#1](https://github.com/ddffcczz/ubusio/pull/1)

## v0.2.2 (2026-12-04)

Fixes three defects of subscriptions and notifications. No change of the
exported API against v0.2.1.

### Changed (behaviour differs from v0.2.1)

- `Unsubscribe` and `UnsubscribeID` carry the removal through whatever
  happens to their context, which bounds only the wait. A later
  subscription to the same object is sent after it. While the connection is
  lost they return nil: the subscription went with the session.
- `NotifyWait` returns one result for a subscriber that ubusd lists
  several times. It is done when every delivery is answered, holds the data
  of all and the first status other than `StatusOK`.

### Fixed

- `Unsubscribe` or `UnsubscribeID` with an already ended context forgot the
  subscription without removing it at ubusd; subscribing again then
  delivered twice.
- A target removed before the subscription to it was recorded left a path
  subscription marked as made, so it was not made again when the object
  returned. A watched path now stays pending; a `Subscribe` that was making
  the subscription returns `StatusNotFound` and keeps nothing it added.
  `OnTargetRemoved` is called in both cases.
- `NotifyWait` did not return before its context ended when another client
  had subscribed the same subscriber to the object twice.

### Known issues

- If the removal request of `Unsubscribe` or `UnsubscribeID` cannot be sent
  in time (a stuck socket, no free in-flight slot; the limit is the request
  timeout, or a later deadline of the call), the subscription stays at ubusd
  until the `Subscriber` is closed, and subscribing again then delivers
  twice. The error is returned if the call still waits.

### Project

- golangci-lint, CodeQL and OpenSSF Scorecard run on GitHub, the actions
  are pinned by commit and kept up to date by Dependabot. The security
  policy says how to report a vulnerability.

## v0.2.1 (2026-12-04)

Fixes the known issues listed for v0.2.0. No change of the exported API.

### Changed (behaviour differs from v0.2.0)

- The default request timeout bounds a whole operation, as one budget for
  all its steps: also the wait for a new connection and for a restore
  under way, in `Notify`, `NotifyWait`, `AddObject`, `Listen`, `Monitor`,
  `NewSubscriber`, `Subscribe` (also `Conn.Subscribe`), `Watch` and
  `SubscribeID`. Such a call without a context deadline now fails with
  `context.DeadlineExceeded` instead of waiting for the connection, or for
  several requests that each stayed within the timeout. A deadline of the
  caller replaces the timeout as before; `WithRequestTimeout(0)` disables
  it.
- The subscription changes of one `Subscriber` take turns.
- `Subscribe` of a path that the subscriber only watches, because the
  object is missing, tries again and returns `StatusNotFound` (the watch
  stays) instead of nil.

### Fixed

- A call waiting for another subscription change, in particular for the
  first `Subscribe` or `Watch` of a connection, ignored its own context.
- A `Subscribe`, `Watch` or `SubscribeID` whose context ended after the
  request was sent failed but could leave the subscription at ubusd. It is
  now removed, without delaying the return of the call; `Conn.Subscribe`
  does not wait for its cleanup either once its context has ended.
- A concurrent `Subscribe`, `Watch` or `SubscribeID` for the same target
  could report success before the subscription existed, also when it then
  failed.
- Subscribing one `Subscriber` to the same object by path and by id left
  two subscriptions at ubusd: notifications arrived twice and `NotifyWait`
  of the object could time out. It now subscribes once, and removing one
  of the two keeps the other.
- A lazy connection attempt cut off by a context deadline could report a
  socket `i/o timeout` instead of `context.DeadlineExceeded`.
- `Subscribe` racing with the appearance of the object could report
  `StatusNotFound` although the subscription was being made.

### Known issues (present in v0.2.0 as well)

- `Unsubscribe` or `UnsubscribeID` whose context has already ended forgets
  the subscription without removing it at ubusd. It stays until the
  `Subscriber` is closed; subscribing again then delivers twice.
- A target removed at the very moment its subscription is confirmed can be
  recorded as subscribed; a path subscription is then not made again when
  the object returns.

## v0.2.0 (2026-12-04)

### Added

- `Conn.Shutdown(ctx)`: graceful close. While draining, external calls and
  new registrations fail with `ErrShuttingDown`, calls made with the
  context of a running handler of the connection and requests in flight
  complete, late requests are answered with `StatusNotFound`, nothing
  reconnects, and the socket stays open until the drain ends. Results are
  per caller: nil, the caller's own context error (wrapped; that caller
  forces the close) or `ErrShutdownAborted`. `ErrShutdownInHandler` for a
  handler context of the same connection.
- File descriptor passing (SCM_RIGHTS): `Conn.CallFD`/`CallIDFD` send a
  descriptor with a call and return the one attached to the final status;
  `Request.TakeFD` and `Request.SetReplyFD` on the handler side.
  Descriptors are tracked and closed on every drop path and on
  `Conn.Close`. The receive path uses `recvmsg` (see Performance below
  and docs/fd.md). Covered by
  `TestCompatFD` and `TestCompatFDGo` against the real ubusd.
- `Conn.Monitor`: support for the ubus monitor interface (`ubus monitor`):
  typed `MonitorEvent`s with decoded message attributes, filters, bounded
  queue with drop counting (`Monitor.Dropped`,
  `Stats.DroppedMonitorMessages`), detection of reports lost by ubusd
  (`Monitor.Missed`), restoration after reconnect. Needs root. Protocol
  notes in docs/monitor.md. Covered by
  `TestCompatMonitor` against the real ubusd.

### Changed (behaviour differs from v0.1.2)

- The connection lifecycle was redesigned: only one connection attempt at
  a time (in reconnect mode only the background loop dials), `Close`
  interrupts any blocked I/O and never waits for registration locks,
  replies owed by the library go through a bounded per-session queue
  (`Stats.DroppedReplies`), `Object.Remove` honours its context and
  refuses calls not started before removing the object.
- `Objects` and wildcard `Lookup` are bounded by `WithReplyLimits` like call
  results (`ErrTooManyReplies`; `Objects` returns the objects received so
  far). Systems with more than 1024 objects need higher limits.
- A registration closed by its owner leaves `RestoreStatus` and is not
  restored.
- Closing a listener, subscriber, monitor or object discards its queued,
  not yet started work and returns its budget; `Conn.Close` does the same
  for everything queued, also behind a running handler.
- Performance: one timer per connection serves the default request
  timeout instead of a context per call; a write deadline is set only for
  a write that has to wait; on Linux one `recvmsg` takes several messages
  and a caller is woken once for the replies it brought; NUL checks in
  blobmsg decoding are faster. A call that takes one reply is woken for it
  together with the final status: a single reply that cannot be decoded is
  therefore reported when the status arrives (or the call times out), not
  at once.

### Fixed (including corrections to the additions above made before any release)

- `Shutdown` waits for a `Subscribe` (also `Conn.Subscribe`),
  `Watch` or `SubscribeID` under way instead of closing the connection
  under it.
- No callback (event, monitor, `OnSubscribers`, `OnTargetRemoved`) begins
  any more once the connection was closed by force, except one whose start
  was decided just before (docs/lifecycle.md); `CallFD` and `TakeFD` do not
  return a descriptor that such a close has already closed; before
  closing, a drain waits for ubusd to confirm that it has processed the
  last replies, so that they are not lost with the connection. The wait is
  best effort and bounded by five seconds: with a daemon that does not
  answer, `Shutdown` returns nil after it, and a `Shutdown` with a shorter
  context returns its context error.
- Lifecycle fixes after review: registration changes are carried through
  by the library (the caller's context bounds only the wait; an abandoned
  creation is undone, an abandoned removal goes on), so a registration
  closed during a restore or repair no longer stays at ubusd and a new
  `Monitor` cannot be removed by the previous one's `Close`. Calls and
  notifications queued on a lost session no longer run after a reconnect.
  A stream of incoming requests cannot hold `Shutdown`. Only the context
  of a handler that is still running (or of an open deferred request)
  counts while draining. A call picked by a worker but not started is
  refused before `Object.Remove` removes the object. `Backoff` functions
  may call `Close`. A refused `Monitor` no longer leaves the larger
  message limit set. Work waiting for a lost session is released as soon
  as the link is lost and counted when nobody is told. An object whose
  registration reply arrives late is removed. A monitor or listener
  registration completing during `Shutdown` is withdrawn like the others.
  An object whose id arrives after its caller gave up is removed once. A
  registration counts as outstanding work for `Shutdown` from start to
  end, and the caller's deadline can extend a registration or removal but
  never cut it short, also with `WithRequestTimeout(0)`. A refused
  `add_object` leaves no route to an id that preceded the refusal.
- Reply limits apply to listings only (not to the lookup of an exact
  path or the calls using it); `Stats` reports `FDsLost`; oversized
  MONITOR messages are accepted only while a monitor is registered on the
  session; `CallFD` returns no file with `ErrFDLost`.
- Monitor: reports use about a quarter of the memory budget (docs/monitor.md); reports
  up to 1 MiB are accepted even with a smaller `WithMaxMessageSize`; a
  registration whose reply is lost is removed again; handler panics are
  recovered; repeated `MonitorTypes` options add up.
- Descriptors that nobody asked for are closed on arrival and a request
  keeps at most one (a hostile object owner could make a process hold
  thousands by flooding statuses). Lost ancillary data is counted
  (`Stats.FDsLost`) and reported by `CallFD` as `ErrFDLost`. Documented
  that received descriptors are untrusted.
- Requests being written when `Conn.Close` is called fail with
  `ErrClosed` as documented, not with `ErrConnectionLost`.
- A connection lost while `Dial` was still finishing is reconnected in the
  background without waiting for the next request.

### Known issues (older than this release; `Monitor` itself is new)

- The default request timeout does not bound the wait for a new
  connection in `Notify`, `NotifyWait`, `AddObject`, `Listen`, `Monitor`,
  `NewSubscriber`, `Subscribe`, `Watch` and `SubscribeID`; a second
  subscription change of the same `Subscriber` waits for the first one
  regardless of its own context. Pass contexts with deadlines.
- If the context of `Subscribe` or `SubscribeID` ends after the request
  was sent, the call fails but ubusd may keep the subscription:
  notifications can reach the handler and `Unsubscribe` reports not found
  until the `Subscriber` is closed.
- `Subscribe` racing with the appearance of the object can report
  `StatusNotFound` although the subscription is being made.

### Tests, tooling and documentation

- Tests: the check for leaked goroutines no longer depends on the name of
  the checkout directory; added tests of racing state transitions with
  hanging handlers, of starts during `Close`, of the round trip that ends
  a drain and of the atomicity of the admission gate.
- Integration tests runnable on a target without Docker
  (`compat/bundle.sh`, `compat/run-on-target.sh`); the libubus peer is
  optional. Lifecycle stress (`make stress`, short run in `scripts/ci.sh`)
  and an API comparison with the last release (`make apidiff`).
- Benchmark harness against libubus (`make bench`, `compat/bench.sh`,
  `compat/benchgo`, `compat/benchc.c`) and first results from a virtual
  machine and, separately, from an MT7981 router with OpenWrt 25.12.5,
  where ubusio is considerably slower than libubus
  (docs/benchmarks.md). `compat/bundle.sh` also builds the benchmark, and
  `compat/bench-on-target.sh` runs it on a target.
- Performance baseline and comparison on two physical routers
  (docs/performance-baseline.md, docs/performance-results.md).
- CI prints statement coverage per package and in total (without the
  test-only `internal/fakeubusd` and the benchmark driver) and fails below minimums set in
  `scripts/ci.sh`.
- docs/size.md and scripts/size.sh: binary size analysis. ubusio adds
  about 330 KB to a Go program that already links net and fmt; the rest of
  a standalone client is the Go runtime, net and fmt. No code change.

### Verification

Unit, compatibility and stress runs on two physical routers (OpenWrt
25.12.5 on arm64, OpenWrt 21.02.2 on ARMv7) against private instances of
their ubusd, on an arm64 virtual machine (21.02 and 25.12, with the race
detector) and, with x86-64 binaries, under emulation. No amd64 or mips
hardware. Restarts of the system ubusd and a reboot on both routers.
Counts, commits and the runs not made are in
[docs/compatibility.md](docs/compatibility.md#verification-of-v020).
Comparison with libubus on both routers, where libubus is faster:
[docs/performance-results.md](docs/performance-results.md). Exported API
against v0.1.2: only additions
([docs/api-diff-v0.1.2.md](docs/api-diff-v0.1.2.md)).

## v0.1.2 (2026-12-02)

No code changes since v0.1.1.

- Added GitHub Actions CI (`scripts/ci.sh`), `SECURITY.md` and README
  badges (CI, Go Reference, version, licence, Go version).
- LICENSE names the copyright holder in full.
- README status wording: "Pre-1.0".

## v0.1.1 (2026-12-02)

Fixes:

- `Notify`/`NotifyWait` issued around a reconnect used the object id of
  the previous connection (NOT_FOUND). Ids are now bound to the
  connection they belong to; operations on a registration that is not
  active on the current connection return `ErrNotRegistered`.
- After `Conn.Close`, events, notifications and calls already queued
  behind a busy handler could still run. Queued work is now discarded.
- A cancelled context was only noticed after all buffered replies had
  been processed. It now ends the request at once; `CallMany` returns
  the replies collected so far with the error.

Limits:

- `WithMemoryBudget` (default 4 MiB): one budget for all data a
  connection buffers (replies, events, notifications, method calls),
  with a per-message overhead so that floods of small messages are
  bounded too. Exceeding it fails requests with `ErrMemoryBudget`, drops
  events/notifications and answers calls with the overload status;
  `Stats` reports refusals and buffered bytes.
- `WithReplyLimits` (default 1024 replies / 4 MiB) for what `CallMany`,
  `CallIDMany` and `NotifyWait` accumulate (`ErrTooManyReplies`).
- `Call`/`CallID` stop at the second reply without buffering the rest
  of the stream.

Reconnect:

- Registrations that fail to restore are retried with backoff
  (`WithRestoreRetry`, default 8 tries); permission errors and invalid
  names are final. `Conn.RestoreStatus` lists registrations that are not
  active. Calls are never retried.

Compatibility bench: new scenarios (reconnect during notifications,
partial restore, close with full queues, cancellation during a reply
stream, memory budget), all passing against OpenWrt 21.02 and 25.12 on
arm64, arm/v7 and amd64; unit tests also run on every architecture.

## v0.1.0

First release.

- `blobmsg`: lossless encoder/decoder for all blobmsg types with strict
  validation and size/depth limits; strict struct and map mapping
  (`Decode`, `Encode`, `UnmarshalInto`, `Table.Map`) with explicit
  integer widths, overflow checks and duplicate-key errors.
- Connection: `Dial` with default and legacy socket paths, lookup and
  listing (exact, `prefix*`, all) with method signatures, calls
  (`Call`, `CallMany`, `CallEach`, `CallInto`, by path or id), typed
  status errors, message size check before sending, request and write
  timeouts.
- Objects: exported methods with signatures, multiple and deferred
  replies, caller user/group, bounded handler pool with overload status.
- Events: listeners with exact/prefix patterns, sending.
- Subscriptions: subscribe/watch by path or id, notifications with and
  without replies, subscriber presence callbacks, target removal.
- Lifetime: idempotent `Close` and `CloseOnDone(ctx)` on every
  registration; lazy connect and automatic reconnect restoring objects,
  listeners and path subscriptions.
- Verified against ubusd, the ubus CLI and libubus of OpenWrt 21.02 and
  25.12 on arm64, arm/v7 and amd64 (`compat/`).

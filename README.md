# ubusio

[![CI](https://github.com/ddffcczz/ubusio/actions/workflows/ci.yml/badge.svg)](https://github.com/ddffcczz/ubusio/actions/workflows/ci.yml)
[![golangci-lint](https://img.shields.io/github/check-runs/ddffcczz/ubusio/main?nameFilter=golangci-lint&label=golangci-lint)](https://github.com/ddffcczz/ubusio/actions/workflows/ci.yml?query=branch%3Amain)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/ddffcczz/ubusio/badge)](https://scorecard.dev/viewer/?uri=github.com/ddffcczz/ubusio)
[![Go Reference](https://pkg.go.dev/badge/github.com/ddffcczz/ubusio.svg)](https://pkg.go.dev/github.com/ddffcczz/ubusio)
[![Version](https://img.shields.io/github/v/tag/ddffcczz/ubusio?sort=semver&label=version)](https://github.com/ddffcczz/ubusio/tags)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Go Version](https://img.shields.io/badge/Go-1.23+-00ADD8.svg)](go.mod)

A pure-Go client and server library for [ubus](https://openwrt.org/docs/techref/ubus),
the OpenWrt micro bus.

ubusio speaks the ubus wire protocol directly over the ubusd unix socket.
It uses only the Go standard library: no cgo, no `libubus`, no spawning of
the `ubus` command line tool. Binaries are static and cross-compile to any
router architecture Go supports (`arm`, `arm64`, `mips`, `mipsle`, `386`,
`amd64`, ...).

## Status

**Pre-1.0.** The API may still change before v1.0.0. All features
below are implemented and covered by unit tests against an in-process
stand-in for ubusd. These unit tests, and the compatibility and stress
tests of the same library code against private instances of ubusd with
the ubus CLI and libubus, pass on two physical routers: arm64 with
OpenWrt 25.12.5 and ARMv7 with OpenWrt 21.02.2, including 10 minute stress
runs. Virtual machine and emulation runs are listed separately under
[Compatibility](#compatibility). amd64 and mips hardware has not been used.

| Area | State |
|---|---|
| `blobmsg` encoding/decoding | implemented, unit + fuzz tested |
| Connection, lookup, object listing (incl. `prefix*` wildcards), calls | implemented |
| Exporting objects and method handlers | implemented |
| Events: listen (patterns), send | implemented |
| Subscriptions and notifications (both sides) | implemented |
| File descriptor passing (SCM_RIGHTS) | implemented; verified against the real ubusd of 25.12.5 (arm64) and 21.02 (ARMv7, arm64) |
| Traffic monitor (`ubus monitor`, root only) | implemented; verified against the real ubusd of 25.12.5 (arm64) and 21.02 (ARMv7, arm64) |
| Reconnect with restoration of objects, listeners and subscriptions | implemented |
| Compatibility test bench against real `ubusd`/`libubus` | [compat/](compat/) |

## Usage

```sh
go get github.com/ddffcczz/ubusio
```

```go
conn, err := ubusio.Dial(ctx)                    // /var/run/ubus/ubus.sock
info, err := conn.Call(ctx, "system", "board", nil)
model, _ := info.String("model")

var sysinfo struct {
	Uptime int64 `blobmsg:"uptime"`
	Memory struct {
		Free int64 `blobmsg:"free"`
	} `blobmsg:"memory"`
}
err = conn.CallInto(ctx, "system", "info", nil, &sysinfo)

objs, err := conn.Objects(ctx, "network.interface.*")

obj, err := conn.AddObject(ctx, "demo", []ubusio.Method{{
	Name: "hello",
	Args: []ubusio.ArgSignature{{Name: "name", Type: blobmsg.TypeString}},
	Handler: func(ctx context.Context, req *ubusio.Request) error {
		name, _ := req.Args.String("name")
		return req.Reply(map[string]any{"message": "hello " + name})
	},
}})

l, err := conn.Listen(ctx, func(ev ubusio.Event) { /* ... */ }, "network.*")
err = conn.Send(ctx, "demo.started", map[string]any{"pid": 1})

// Like `ubus monitor`: every message ubusd receives or sends (root only).
mon, err := conn.Monitor(ctx, func(ev ubusio.MonitorEvent) {
	fmt.Println(ev.Client, ev.Type, ev.ToClient, ev.Path, ev.Method, ev.Data)
}, ubusio.MonitorTypes(ubusio.MessageInvoke), ubusio.MonitorExcludeSelf())
defer mon.Close()

// A descriptor goes with the call; the method may return one too.
_, replyFD, err := conn.CallFD(ctx, "demo", "upload", nil, os.Stdin)

sub, err := conn.NewSubscriber(ctx, func(ctx context.Context, n *ubusio.Request) error {
	return nil
})
err = sub.Watch(ctx, "hostapd.wlan0")
err = obj.Notify(ctx, "changed", map[string]any{"value": 42})
```

More in [example_test.go](example_test.go) and the package documentation.

### Behaviour worth knowing

- **Values.** Decoding is lossless: a `blobmsg.Table` keeps field order,
  the exact wire type of each value (`int8`/`int16`/`int32`/`int64`,
  `float64`, `string`, nested `Table`/`Array`) and duplicate names.
  Higher-level views are strict: `Table.Map()` and `blobmsg.Decode` (into
  structs with `blobmsg:"name"` tags) reject duplicate names unless
  last-wins is requested, never use Go `int`, and fail on integer
  overflow. On encoding, Go `int` is sent as INT32 when it fits, else
  INT64; `bool` as INT8.
- **Calls.** `Call` returns the single data reply and fails with
  `ErrMultipleReplies` if a method sends more than one; `CallMany` returns
  all, `CallEach` streams them, `CallInto` decodes into a struct. A path
  ending in `*` must match exactly one object (`ErrMultipleObjects`
  otherwise); `Objects` lists matches. Operations without a context
  deadline get a default timeout (30 s) for the operation as a whole, the
  wait for a new connection included, and every socket write is bounded by
  a write timeout (10 s) so a stuck ubusd cannot block goroutines.
- **Errors** are `*ubusio.Error` wrapping a `Status` or one of the `Err*`
  values; use `errors.Is(err, ubusio.StatusNotFound)`. They never contain
  call data.
- **Size limit.** Messages over 1 MiB are refused before sending
  (`ErrMessageTooLarge`): ubusd would drop the whole connection.
- **Memory.** Everything a connection has received but not yet consumed
  (replies, queued events, notifications and method calls) shares one
  budget, 4 MiB by default (`WithMemoryBudget`). Beyond it requests fail
  with `ErrMemoryBudget`, events, notifications and monitor reports are dropped and method
  calls get the overload status, all counted in `Conn.Stats`. `CallMany`,
  `NotifyWait` and the listings of `Objects` and wildcard `Lookup`
  accumulate at most 1024 replies / 4 MiB
  (`WithReplyLimits`, `ErrTooManyReplies`; `Objects` returns what it got); `CallEach` streams without
  accumulating. A cancelled context ends a request at once, even with
  replies buffered.
- **Handlers** run on a bounded worker pool (default 4 workers, queue 64).
  When it is full, calls are answered with `StatusNoMemory`
  (configurable). Event listeners and subscribers receive their messages
  one at a time, in order; when they fall behind, excess messages are
  dropped and counted (`Listener.Dropped`, `Subscriber.Dropped`, `Monitor.Dropped`,
  `Conn.Stats`).
- **Events and notifications are best-effort.** ubusd silently drops
  messages for a client whose output queue exceeds 1 MiB, and the
  protocol has no sequence numbers, so such loss cannot be detected.
  Consumers that track state should resynchronise by querying
  periodically. Events are not delivered back to the connection that
  sent them.
- **Monitor.** `Conn.Monitor` needs root; ubusd keeps one monitor per
  connection (`ErrMonitorActive`) and reports all traffic, including call
  data. See [docs/monitor.md](docs/monitor.md).
- **Lifecycle.** `Conn.Close` is immediate and never waits for handlers
  (safe to call from one). `Conn.Shutdown(ctx)` refuses new work, lets
  running and queued handlers finish and reply (they may still make calls
  with their context while they run), waits for requests in flight, then closes. Each
  `Shutdown` caller gets its own result: nil when drained, its context
  error when its own context ended (the connection is then closed by
  force), `ErrShutdownAborted` when somebody else forced it. After `Close`
  of a listener, subscriber, monitor or object no new handler of it
  starts and queued work is discarded.
- **Waiting is not stopping.** `Close`, and a `Shutdown` whose context
  ends, stop *waiting* for handlers; they cannot stop their execution. A
  running handler goes on after they return, cancelling its context only
  asks it to end, and its side effects are neither prevented nor undone.
  When the context of `Shutdown` ends, it guarantees that the connection
  is closed, not that user code or its side effects have stopped.
  Track your handlers if you need to know they have finished. See
  [docs/lifecycle.md](docs/lifecycle.md).
- **Registrations** (`AddObject`, `Listen`, `Monitor`, `NewSubscriber`/`Subscribe`)
  return handles with an idempotent `Close` and `CloseOnDone(ctx)`.
  The `ctx` passed to these calls bounds only the wait for the registration
  (the convention of `net.Dialer.DialContext`), not the lifetime of the
  registration; use `CloseOnDone` to tie a registration to a context.
  With `WithReconnect` or `WithLazyConnect`, active registrations are
  restored from their descriptors on the new connection; closed ones are
  not. Registrations that fail to restore are retried with backoff
  (`WithRestoreRetry`, default 8 tries; permission errors are final) and
  listed by `Conn.RestoreStatus`; operations on them return
  `ErrNotRegistered` meanwhile. Requests in flight when the connection
  breaks fail with `ErrConnectionLost` and are never retried.
- **Object ids change on reconnect.** ubusd assigns new ids and drops
  remote subscriptions to the old objects; remote subscribers must
  subscribe again (libubus auto-subscribe and this library's path
  subscriptions do so when `ubus.object.add` announces the object).
  Path subscriptions made here re-resolve the path and resubscribe when
  the remote service restarts.
- **File descriptors.** `CallFD` and `Request.TakeFD`/`SetReplyFD` pass
  one descriptor with a call and one with the final status (SCM_RIGHTS);
  see [docs/fd.md](docs/fd.md).
- **Not supported:** libubus channels.

## Goals

- Complete coverage of the ubus client protocol: lookup, call, objects,
  events, subscribe/notify.
- Safe by default: strict decoding with size and depth limits, bounded
  queues and in-flight limits, context-aware calls, errors that never echo
  request payloads.
- Predictable concurrency: one reader goroutine per connection, handlers
  run on a bounded worker pool, ordered delivery per listener.
- Optional automatic reconnect that re-registers objects, event listeners
  and subscriptions.

## Compatibility

Targets are OpenWrt 25.12 and 21.02, default socket
`/var/run/ubus/ubus.sock`. 19.07 and older (`/var/run/ubus.sock`, tried as
a fallback) are not targeted.

What was run for v0.2.0, by kind of environment. For v0.2.2 the runs on
both routers were repeated, 10 minute stress runs included, and those on
the virtual machine with shorter stress runs; emulation was not repeated.
Details and test counts: [docs/compatibility.md](docs/compatibility.md).

| Kind | Environment | Arch | Result |
|---|---|---|---|
| Hardware | MediaTek MT7981 router, OpenWrt 25.12.5; private instances of its `ubusd` | arm64 | unit, compatibility (C peer, ACL) and 10 minute stress runs passed; no race detector |
| Hardware | Orange Pi Zero, OpenWrt 21.02.2; private instances of its `ubusd` | ARMv7 | the same; no race detector (Go has none for 32-bit ARM) |
| Virtual machine | Debian 11, kernel 5.10; `ubusd` and libubus built from the 21.02 and 25.12 commits | arm64 | compatibility passed for both releases, plain and with the race detector; unit tests and 3 minute stress runs with the race detector passed |
| Emulation | x86-64 macOS test binaries under Rosetta; in-process stand-in, no real `ubusd` | amd64 | unit and 3 minute stress runs with the race detector passed; macOS uses the unbuffered receive path |
| Emulation | x86-64 test binaries under qemu-user 7.2 on that virtual machine, against its arm64 `ubusd` | amd64 | compatibility, unit (2 skipped: qemu does not report truncated ancillary data) and 3 minute stress runs passed; no race detector |
| Not run | amd64 hardware; mips, mipsle (cross-compiled and vetted only) | | |

Details per feature: [docs/compatibility.md](docs/compatibility.md).

Go: the module declares `go 1.23`. Binaries are meant to be cross-compiled
on a build host with `CGO_ENABLED=0`; the Go version shipped in a router
SDK does not matter.

## Benchmarks

Against libubus on the two physical routers, v0.2.2: medians of 7 runs of
the ubusio client and 14 of the libubus client, taken in the same sessions.
**libubus is faster in every speed row on both boards and uses much less
client CPU and, with few clients, memory.** The Go client also does more
work per call, and the 8 and 64 client rows compare one Go process with as
many C processes. No row differs beyond the spread of the runs from the
client measured before the release (4c024fa). Ranges and method:
[docs/benchmarks-v0.2.2.md](docs/benchmarks-v0.2.2.md); earlier
measurements, among them a virtual machine run of an older client (it says
nothing about routers):
[docs/performance-results.md](docs/performance-results.md),
[docs/benchmarks.md](docs/benchmarks.md).

| Metric (median) | MT7981: libubus | MT7981: ubusio | Orange Pi Zero: libubus | Orange Pi Zero: ubusio |
|---|---:|---:|---:|---:|
| Small call p50, µs | 87 | 271 | 174 | 334 |
| Small call p99, µs | 203 | 618 | 206 | 554 |
| 64 KiB call p50, µs | 983 | 1 704 | 1 258 | 3 252 |
| Calls/s, 1 client | 10 796 | 3 455 | 5 842 | 2 822 |
| Calls/s, 8 clients | 15 857 | 8 910 | 13 678 | 8 138 |
| Calls/s, 64 clients | 13 481 | 10 391 | 10 456 | 8 120 |
| CPU µs/call, 1 client | 29.8 | 226 | 56.6 | 405 |
| CPU µs/call, 64 clients | 47 | 95.6 | 74 | 266 |
| Events sent/s | 14 771 | 4 316 | 9 375 | 3 437 |
| Events received/s | 14 217 | 11 260 | 9 320 | 5 726 |
| Incoming invoke p50, µs | 88.4 | 382 | 171 | 454 |
| List 1000 objects p50, µs | 6 697 | 9 448 | 9 898 | 14 109 |
| Connect, lookup, call p50, µs | 606 | 1 474 | 527 | 1 640 |
| Process start to exit p50, µs | 2 908 | 7 842 | 3 695 | 12 125 |
| Idle VmRSS, KB | 854 | 3 924 | 532 | 3 144 |
| After sequential calls VmRSS, KB | 1 048 | 8 556 | 872 | 7 904 |

## Development

```sh
make ci      # gofmt check, go vet, race tests, cross-compilation
make fuzz    # run every fuzz target for FUZZTIME (default 30s)
```

## License

MIT, see [LICENSE](LICENSE).

ubusio is an independent implementation written from the public
description of the ubus wire protocol; the upstream sources were consulted
only to verify protocol facts and compatibility, and no code from ubus or
libubox was copied.

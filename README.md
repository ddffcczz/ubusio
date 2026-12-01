# ubusio

A pure-Go client and server library for [ubus](https://openwrt.org/docs/techref/ubus),
the OpenWrt micro bus.

ubusio speaks the ubus wire protocol directly over the ubusd unix socket.
It uses only the Go standard library: no cgo, no `libubus`, no spawning of
the `ubus` command line tool. Binaries are static and cross-compile to any
router architecture Go supports (`arm`, `arm64`, `mips`, `mipsle`, `386`,
`amd64`, ...).

## Status

**Pre-release.** The API may still change until v0.1.0. All features
below are implemented and covered by unit tests against an in-process
stand-in for ubusd; the bench against real ubusd/libubus has not been run
yet.

| Area | State |
|---|---|
| `blobmsg` encoding/decoding | implemented, unit + fuzz tested |
| Connection, lookup, object listing (incl. `prefix*` wildcards), calls | implemented, tested against an in-process fake ubusd |
| Exporting objects and method handlers | implemented, tested against an in-process fake ubusd |
| Events: listen (patterns), send | implemented, tested against an in-process fake ubusd |
| Subscriptions and notifications (both sides) | implemented, tested against an in-process fake ubusd |
| Reconnect with restoration of objects, listeners and subscriptions | implemented, tested against an in-process fake ubusd |
| Compatibility test bench against real `ubusd`/`libubus` | scripts in [compat/](compat/), not yet run |

## Usage

```sh
go get github.com/ddffcczz/ubusio
```

```go
conn, err := ubusio.Dial(ctx)                    // /var/run/ubus/ubus.sock
info, err := conn.Call(ctx, "system", "board", nil)
model, _ := info.String("model")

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

sub, err := conn.NewSubscriber(ctx, func(ctx context.Context, n *ubusio.Request) error {
	return nil
})
err = sub.Watch(ctx, "hostapd.wlan0")
err = obj.Notify(ctx, "changed", map[string]any{"value": 42})
```

More in [example_test.go](example_test.go) and the package documentation.

### Behaviour worth knowing

- **Values.** Data is a `blobmsg.Table` (ordered, keeps duplicates);
  `Table.Map()` gives a plain `map[string]any` with ubus CLI conventions.
  Go `int` is sent as INT32 when it fits, else INT64; `bool` as INT8.
- **Calls** return the first data reply; `CallEach` sees all of them.
  Requests without a context deadline get a default timeout (30 s).
- **Errors** are `*ubusio.Error` wrapping a `Status` or one of the `Err*`
  values; use `errors.Is(err, ubusio.StatusNotFound)`. They never contain
  call data.
- **Size limit.** Messages over 1 MiB are refused before sending
  (`ErrMessageTooLarge`): ubusd would drop the whole connection.
- **Handlers** run on a bounded worker pool (default 4 workers, queue 64).
  When it is full, calls are answered with `StatusNoMemory`
  (configurable). Event listeners and subscribers receive their messages
  one at a time, in order; when they fall behind, excess messages are
  dropped and counted.
- **Events** are not delivered back to the connection that sent them
  (ubusd behaviour).
- **Reconnect** (`WithReconnect`, `WithLazyConnect`): objects, event
  listeners and path subscriptions are restored on the new connection;
  object ids change. Requests in flight when the connection breaks fail
  with `ErrConnectionLost` and are never retried.
- **Not supported:** file descriptor passing, the monitor interface,
  libubus channels.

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

Target ubusd releases (to be verified by the compatibility bench):

| OpenWrt release | Default socket path | State |
|---|---|---|
| 25.12 | `/var/run/ubus/ubus.sock` | planned |
| 21.02 | `/var/run/ubus/ubus.sock` | planned |
| 19.07 and older | `/var/run/ubus.sock` (fallback) | not targeted |

Details per feature: [docs/compatibility.md](docs/compatibility.md).

Go: the module declares `go 1.23`. Binaries are meant to be cross-compiled
on a build host with `CGO_ENABLED=0`; the Go version shipped in a router
SDK does not matter.

## Development

```sh
make ci      # gofmt check, go vet, race tests, cross-compilation
make fuzz    # run every fuzz target for FUZZTIME (default 30s)
```

## License

MIT, see [LICENSE](LICENSE).

This is an independent implementation of the ubus wire protocol written
from its public description; it contains no code from the ubus or libubox
projects.

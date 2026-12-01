# ubusio

A pure-Go client and server library for [ubus](https://openwrt.org/docs/techref/ubus),
the OpenWrt micro bus.

ubusio speaks the ubus wire protocol directly over the ubusd unix socket.
It uses only the Go standard library: no cgo, no `libubus`, no spawning of
the `ubus` command line tool. Binaries are static and cross-compile to any
router architecture Go supports (`arm`, `arm64`, `mips`, `mipsle`, `386`,
`amd64`, ...).

## Status

**Work in progress — not yet usable.** The API is unstable until v0.1.0.

| Area | State |
|---|---|
| `blobmsg` encoding/decoding | implemented, unit + fuzz tested |
| Connection, lookup, object listing (incl. `prefix*` wildcards), calls | implemented, tested against an in-process fake ubusd |
| Exporting objects and method handlers | implemented, tested against an in-process fake ubusd |
| Events: listen (patterns), send | implemented, tested against an in-process fake ubusd |
| Subscriptions and notifications (both sides) | implemented, tested against an in-process fake ubusd |
| Reconnect with restoration of objects, listeners and subscriptions | implemented, tested against an in-process fake ubusd |
| Compatibility test bench against real `ubusd`/`libubus` | scripts in [compat/](compat/), not yet run |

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

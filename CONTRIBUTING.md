# Contributing to ubusio

Thanks for your interest. ubusio is a pure-Go implementation of the
[ubus](https://openwrt.org/docs/techref/ubus) wire protocol for OpenWrt.
Bug reports, protocol fixes and compatibility findings are welcome.

## Project rules

- **Pure Go, standard library only.** No cgo, no external modules, no
  spawning of `ubus` or other binaries. The module must keep building with
  `CGO_ENABLED=0` for the router targets listed in `scripts/ci.sh`.
- **Compatible with the original `ubusd`.** Behaviour must work against the
  real daemon of the supported OpenWrt releases (21.02 and 25.12, see
  [docs/compatibility.md](docs/compatibility.md)). If you find a difference
  between daemon versions, document it in that file.
- **Independent implementation.** ubusio is an independent implementation
  written from the public description of the ubus wire protocol; the
  upstream sources were consulted only to verify protocol facts and
  compatibility, and no code from ubus or libubox was copied.
  - Do not copy, translate or paste source code, comments or tests from
    libubus, libubox or ubusd, not even in small parts.
  - Do not add or derive anything from the upstream fuzz corpora. Seed
    inputs (in a package's `testdata/`, where it has one, and in the
    `f.Add` calls of fuzz targets) must be written for this project.
  - Real `ubusd`, the `ubus` tool and libubus are used only as black boxes
    by the compatibility bench (`compat/`). Upstream sources may be read to
    verify a protocol fact or a compatibility question, never as a source
    to port.
- **Licence.** By submitting a contribution you agree that it is licensed
  under the MIT licence of this repository (see [LICENSE](LICENSE)). No CLA
  and no sign-off are required at this stage.

## Layout

| Path | Purpose |
|---|---|
| `*.go` (root) | Client and server API: connections, calls, objects, events, subscriptions, reconnect |
| `blobmsg/` | Public blobmsg encoding and decoding |
| `internal/blob` | Low-level blob attribute format |
| `internal/fakeubusd` | In-process stand-in for `ubusd` used by unit tests |
| `compat/` | Tests against the real `ubusd`, `ubus` tool and libubus (Linux only, see [compat/README.md](compat/README.md)) |
| `compat/benchgo`, `compat/benchc.c`, `compat/bench.sh` | Benchmark of ubusio against libubus (`make bench`, see [docs/benchmarks.md](docs/benchmarks.md)) |
| `compat/size/` | Programs measured by `scripts/size.sh` (see [docs/size.md](docs/size.md)) |
| `scripts/` | `ci.sh`, the local and CI gate; `size.sh`; `apidiff.sh` |
| `SECURITY.md` | How to report security problems |
| `docs/` | Protocol and compatibility notes |

## Building and testing

Requires Go 1.23 or newer (see `go.mod`).

```sh
make build        # go build ./...
make test         # unit tests
make race         # unit tests with the race detector
make vet          # go vet ./...
make fmt          # gofmt -w .
make fmt-check    # fail if gofmt would change anything
make fuzz         # every Fuzz* target, FUZZTIME=30s each by default
make cover        # coverage summary
make ci           # gofmt check, vet, race tests, cross-build (scripts/ci.sh)
golangci-lint run # checks of .golangci.yml; CI uses v2.15.0
make compat       # tests against real ubusd/libubus (Linux, see compat/README.md)
make bench        # ubusio vs libubus benchmark (Linux, see docs/benchmarks.md)
make stress       # randomized lifecycle stress under -race (STRESSTIME=2m)
make apidiff      # exported API against the last release (additions only)
```

`make ci` must pass before you open a pull request. It also prints the
statement coverage per package and in total (without `internal/fakeubusd`,
a test-only stand-in, and the programs in `compat/`) and fails when it drops below the minimums set in
`scripts/ci.sh` (84% total, 84% for the root package and `blobmsg`, 92% for
`internal/blob`). New code should come with tests that keep coverage at
least where it is; raise the minimums when coverage grows.

## Tests

- Every new feature and every bug fix needs a test. A fix should come with a
  test that fails without it.
- Unit tests run against `internal/fakeubusd`. Parsers of data received from
  the network (messages, blobs, blobmsg) also need a fuzz target.
- Changes that depend on real daemon behaviour should extend the
  compatibility bench in `compat/` where it is practical.

## Issues

Please use the issue tracker for bugs, protocol or compatibility problems
and feature requests. For security problems follow
[SECURITY.md](SECURITY.md) instead of opening a public issue.

A good bug report contains:

- ubusio version (tag or commit), Go version, target OS and architecture;
- OpenWrt release and `ubusd` version, if known;
- what you did, what you expected and what happened, with a minimal
  reproducer or a short code snippet;
- relevant error values (for example the `ubusio` error or status code) and
  logs.

For a feature request, describe the use case and the ubus behaviour it relies
on.

## Pull requests

- Keep a pull request to one logical change; unrelated cleanups go into
  separate pull requests.
- Describe what changes and why, and link the issue if there is one.
- Include the tests required above and state how you ran them (`make ci`,
  and `make compat` if relevant).
- Update the README and `docs/` when behaviour or the public API changes, and
  add an entry to [CHANGELOG.md](CHANGELOG.md).
- Keep the public API backward compatible; if a break is unavoidable, say so
  in the description.
- By opening the pull request you confirm that you wrote the change yourself
  or have the right to submit it under the MIT licence, and that it follows
  the independence rules above.

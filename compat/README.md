# Compatibility bench

Runs `compat_test.go` (build tag `compat`) against the real ubus
implementation of each OpenWrt release listed in `versions.sh`:

- `ubusd` started privately with `-s <socket>` (and `-A <dir>` for ACLs),
- the `ubus` command line tool,
- `peer.c`, a small C program on libubus.

Covered: calls in both directions (Go -> C, CLI -> Go), multiple data
replies, status codes, `list -v` signatures and wildcard listings,
replies and requests close to the 1 MiB limit, the daemon dropping a
client that sends an oversized message, events in both directions
(`ubus send`, `ubus listen`, libubus handlers), subscriptions and
notifications in both directions (with and without replies), ACLs for an
unprivileged user, `kill -9` of ubusd with automatic reconnect and
restoration, a slow listener under an event flood, notifications while
ubusd is killed and restarted, a partial restore (path taken by another
client) with retry, closing with full queues, cancellation during a
stream of replies, the connection memory budget, file descriptor passing,
the traffic monitor and graceful shutdown. The unit tests of
every package also run on each architecture.

The C side is built natively; test binaries for other architectures run
under qemu-user, talking to the native daemon over the unix socket.

## On a target

`bundle.sh` cross compiles the tests and both benchmark clients into a
directory which is copied to the target. There, `./run-on-target.sh` runs
the compatibility tests and `./bench-on-target.sh` measures the benchmark
scenarios with both clients against the target's own ubusd, runs the
tests, and writes `report.md` with a description of the stand.

## Running

On any Linux host with git, cmake, a C compiler, pkg-config, json-c
headers, Go >= 1.23 and qemu-user:

```sh
compat/run.sh                      # build + test all versions, amd64 arm64 arm/7
ARCHS=amd64 compat/run.sh          # native only
SKIP_BUILD=1 TEST_FLAGS=-test.v compat/run.sh
```

Run as root: ubusd always creates the directory of its compiled-in
default socket path (`/var/run/ubus`) and, without ACL files, refuses to
let unprivileged clients publish objects. The ACL test drops to
`ACL_USER` (default `nobody`).

Go is not needed on the bench host when the test binaries are built
elsewhere:

```sh
for a in arm64: arm:7 amd64:; do
	CGO_ENABLED=0 GOOS=linux GOARCH=${a%%:*} GOARM=${a#*:} \
		go test -tags compat -c -o tests/ubusio-compat-${a%%:*}${a#*:}.test .
done
sudo TESTBIN_DIR=$PWD/tests compat/run.sh
```

With Docker instead:

```sh
docker build -t ubusio-compat compat
docker run --rm -v "$PWD":/src -w /src ubusio-compat compat/run.sh
```

Sources are fetched from the upstream git repositories at the pinned
commits; nothing from them is vendored into this repository.

## Benchmark

`compat/bench.sh` (`make bench`) runs the same workload with ubusio
(`compat/benchgo`) and libubus (`compat/benchc.c`) against each ubusd and
prints a markdown report; see [docs/benchmarks.md](../docs/benchmarks.md).

## On a target, without Docker

`compat/bundle.sh OUTDIR` cross compiles the compatibility and unit test
binaries (`ARCHS="arm64 arm/7 mips mipsle"`) and, given a cross toolchain
with libubus (`PEER_ARCH`, `TOOLCHAIN`, `SYSROOT`), the libubus peer.
Copy one architecture directory to the target and run, as root:

```sh
./run-on-target.sh                  # uses /sbin/ubusd and /bin/ubus
UNIT=1 ./run-on-target.sh           # also the unit tests
```

Every test starts its own `ubusd -s <tmp>/ubus.sock`; the system bus is
not used. With `SOCKET=<path>` an already running private ubusd is used
instead (tests that restart the daemon or need ACL files are skipped).

| Needs | Tests |
|---|---|
| ubusd and the `ubus` CLI only | `TestCompatShutdownGraceful`, `TestCompatShutdownTimeout`, `TestCompatCloseAndRestart`, `TestCompatFDGo`, `TestCompatMonitor`, `TestCompatOversizeDropsClient`, `TestCompatPartialRestore`, `TestCompatCloseWithFullQueues`, `TestCompatLifecycleStress` (`UBUSIO_STRESS=<duration>`, default 3 rounds) |
| also the libubus peer | `TestCompatCallC`, `TestCompatLargeMessages`, `TestCompatObjectsAndCLI`, `TestCompatEvents`, `TestCompatSubscriptions`, `TestCompatReconnect`, `TestCompatEventFlood`, `TestCompatACL`, `TestCompatReconnectDuringNotify`, `TestCompatCancelDuringStream`, `TestCompatMemoryBudget`, `TestCompatFD` |
| root | `TestCompatMonitor`, `TestCompatLifecycleStress`, `TestCompatACL` (also `ACL_USER`); ubusd creates its default socket directory and refuses unprivileged publishing without ACL files |

Without a peer the tests of the second row report SKIP. The peer needs
`libubus` and `libubox` headers and libraries of the target's release.
`compat/run.sh` (Docker or a Linux build host) additionally builds ubusd
and libubus of OpenWrt 21.02 and 25.12 from source and runs the whole
suite, peer included, on the host and under qemu-user.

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
stream of replies and the connection memory budget. The unit tests of
every package also run on each architecture.

The C side is built natively; test binaries for other architectures run
under qemu-user, talking to the native daemon over the unix socket.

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

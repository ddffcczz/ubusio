# Benchmarks: ubusio vs libubus

Status: the harness is complete and builds; **no comparative numbers have
been measured yet**. The development host (macOS, no Docker, no Linux
ubusd) could not run it. Run `make bench` on a Linux host to produce the
report; paste its output into the "Results" section below, with the host
and release it was measured on.

## What is measured

The same scenarios are run by a Go client (`compat/benchgo`, uses ubusio)
and a C client (`compat/benchc.c`, uses libubus; written for this project
against the public libubus API, no upstream code or benchmarks), against
the same ubusd and the same test peer (`compat/peer.c`, object
`compat.c`, a libubus program), for each release in
`compat/versions.sh` (OpenWrt 21.02 and 25.12 builds of ubusd/libubus).

| Scenario | Workload | Metrics |
|---|---|---|
| `call_seq` | sequential `echo` calls to the peer with `{"s": <n bytes>}`, n = 1, 1 KiB, 64 KiB (3000, 3000, 500 calls after 100 warm-up calls); object id looked up once and reused (ubusio: lookup cache) | mean, p50, p99 latency (us); RSS, heap, threads or goroutines |
| `call_conc` | 1, 8, 64 callers, each with its own connection (Go: goroutines; C: processes), small `echo` calls; every caller's clock starts after it is connected and runs 2 s (the C callers' windows may be offset by their start-up) | calls/s |
| `events` | (Go handler queue sized to the burst, drops reported as `dropped_locally`) send: 5000 events to `compat.ev.bench` (the peer listens); receive: the peer emits a burst of 5000 events, the client waits for all | events/s |
| `object` | register one object with one method; round trip of a call from a second connection to its handler (Go: second connection in the same process; C: server in a forked process) | registration time, latency |
| `lookup_list` | list 1000 registered objects with a wildcard lookup, 30 times | mean, p50, p99 (us) |
| `cold_start` | connect, look up, call, close, 300 times | mean, p50, p99 (us) |

Resources: RSS and thread count come from `/proc/self/status` after the
scenario; for Go also the heap in use and the goroutine count. The report
ends with the static size of the stripped Go client
(`CGO_ENABLED=0`, `-ldflags='-s -w'`, no shared libraries) against the C
client plus `libubus.so` and `libubox.so` it needs (unstripped build copies).

`bench.sh` stops with an error if a client exits with a non-zero status.

Each scenario is repeated `BENCH_RUNS` times (default 3) and the median
is reported.

## Running

```sh
make bench                      # builds ubusd/libubus, runs everything, prints markdown
BENCH_RUNS=5 SKIP_BUILD=1 compat/bench.sh > report.md
```

Requirements are those of the compatibility bench (Linux, cmake, a C
compiler, json-c headers, Go >= 1.23); `compat/run.sh` and `compat/bench.sh`
share `compat/build.sh`. ubusd runs on a private socket; nothing touches
other hosts.

## Methodology and caveats

- Both clients talk to the same daemon instance and peer, one run after
  the other. The daemon, the peer and the clients share the machine, so
  absolute numbers include their scheduling; compare only within one run.
- Docker and qemu numbers are relative only: emulation distorts syscall
  and scheduling costs differently for Go and C. The C client is native
  code on whatever host runs the script, so do not mix emulated and native
  runs in one table.
- The comparison is of two client libraries, and the daemon is the
  bottleneck in several scenarios (small calls are dominated by two unix
  socket hops through ubusd). Where the ratio is close to 1 the daemon
  decides, not the client.
- ubusio is a client with a reader goroutine, a bounded worker pool and
  per-call accounting (memory budget, in-flight limit, context handling);
  libubus calls are synchronous in the caller's thread. The latency
  benchmarks use one caller, so they mostly show per-call overhead; the
  concurrent scenario gives ubusio goroutines on a shared runtime and
  libubus one process per caller, which is how C programs usually scale.
- The Go `object` scenario round-trips inside one process (client and
  server connection), the C one across two processes; the call path
  through ubusd is the same, scheduling differs.
- Not covered: TLS-free unix sockets are the only transport; file
  descriptor passing and the monitor interface are not benchmarked.

## What could not be measured here

Everything: no Docker and no Linux host were available in the session that
wrote the harness. What was done instead:

- `compat/benchgo` builds and vets for linux/amd64, arm64, arm, mips
  (`scripts/ci.sh` cross-builds it); the pivot logic of `bench.sh` was
  checked on synthetic input.
- `compat/benchc.c` and the new `peer.c` methods (`burst`, `fdwrite`,
  `fdpipe`) compile without warnings with `-Wall -Wextra` against the
  OpenWrt 25.12 headers using the aarch64 cross toolchain. They have not
  been run: runtime assumptions (for example that `ubus_add_object`
  accepts objects without methods, used by the listing scenario) are
  unverified.
- Static sizes with the toolchains at hand (aarch64, Go 1.27): stripped
  Go benchmark client 2,621,600 bytes (linux/arm64) and 3,014,847 bytes
  (linux/mipsle, softfloat); stripped C benchmark client 68,072 bytes plus
  libubus 230,720 and libubox 406,856 bytes (OpenWrt 25.12 target build, shared).
  The Go number includes the benchmark driver and the runtime, so it is
  larger than a minimal client. Here libubus wins on size by a wide
  margin when the libraries are already on the router, and the Go binary
  is self-contained.

## Results

None yet (see above).

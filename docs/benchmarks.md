# Benchmarks: ubusio vs libubus

The numbers of the current release on physical boards are in
[benchmarks-v0.2.2.md](benchmarks-v0.2.2.md).

Status (2026-12-04): the numbers below are of the client before the
performance changes; the current client is in
[performance-results.md](performance-results.md). Measured on a physical MT7981 router with OpenWrt
25.12.5 and, separately, on a virtual machine against ubusd and libubus of
OpenWrt 21.02 and 25.12 built on it. The two sets differ a lot and must
not be mixed: **virtual machine numbers say nothing about router
performance.** A baseline with profiles, taken on two physical boards
(the MT7981 router and an Orange Pi Zero with OpenWrt 21.02) before the
performance changes, is in
[performance-baseline.md](performance-baseline.md); the comparison after
them is in [performance-results.md](performance-results.md).

## What is measured

The same scenarios are run by a Go client (`compat/benchgo`, uses ubusio)
and a C client (`compat/benchc.c`, uses libubus; written for this project
against the public libubus API, no upstream code or benchmarks), against
the same ubusd and the same test peer (`compat/peer.c`, object
`compat.c`, a libubus program), for each release in
`compat/versions.sh` (OpenWrt 21.02 and 25.12 builds of ubusd/libubus).

| Scenario | Workload | Metrics |
|---|---|---|
| `idle` | connect, one small `echo` call, wait 2 s | resident (RSS) and proportional (PSS) set size of the client |
| `call_seq` | sequential `echo` calls to the peer with `{"s": <n bytes>}`, n = 1, 1 KiB, 64 KiB (3000, 3000, 500 calls after 100 warm-up calls); object id looked up once and reused (ubusio: lookup cache) | mean, p50, p99 latency (us); RSS, heap, threads or goroutines |
| `call_conc` | 1, 8, 64 callers, each with its own connection (Go: goroutines of one process; C: one process each), small `echo` calls; all callers start together and run 2 s | calls/s; client CPU time per call and CPUs busy; RSS and PSS summed over the client processes while all are alive |
| `events` | (Go handler queue sized to the burst, drops reported as `dropped_locally`) send: 5000 events to `compat.ev.bench` (the peer listens); receive: the peer emits a burst of 5000 events, the client waits for all | events/s |
| `object` | register one object with one method; round trip of a call from a second connection to its handler (Go: second connection in the same process; C: server in a forked process) | registration time, latency |
| `lookup_list` | list 1000 registered objects with a wildcard lookup, 30 times | mean, p50, p99 (us) |
| `cold_start` | connect, look up, call, close, 300 times in one process | mean, p50, p99 (us) |
| `cold_exec` | start the client as a new process which connects, looks up, calls and exits, 300 times | mean, p50, p99 of the whole run, as seen by the parent (us) |

Resources: RSS and PSS are read from `/proc/self/smaps_rollup`; a kernel
without it (`CONFIG_PROC_PAGE_MONITOR`) gives only the approximate
`VmRSS`, reported as `client_vmrss_kb_sum`, which can differ a lot from
the exact figure for small processes. RSS counts a shared page once
in every process that maps it, so a sum over 64 C processes counts the
libraries 64 times; PSS divides shared pages among their users. CPU time
is `getrusage` of the client processes only: ubusd and the peer are not
measured. The `rss_kb`, `threads`, heap and goroutine rows of the raw
report come from `/proc/self/status` and the Go runtime after a scenario.
The report ends with the static size of the stripped Go client
(`CGO_ENABLED=0`, `-ldflags='-s -w'`, no shared libraries) against the C
client plus `libubus.so` and `libubox.so` it needs (unstripped build
copies).

`bench.sh` stops with an error if a client exits with a non-zero status.

Each scenario runs in its own client process, is repeated `BENCH_RUNS`
times (default 3), alternating the two clients, and is reported as the
median [lowest - highest] of those runs.

## Running

```sh
make bench                      # builds ubusd/libubus, runs everything, prints markdown
BENCH_RUNS=5 SKIP_BUILD=1 compat/bench.sh > report.md
```

On a target without a toolchain, `compat/bundle.sh` cross compiles both
clients and the peer, and `./bench-on-target.sh` in the copied directory
measures the same scenarios against the target's ubusd and writes a report
which describes the stand (`RUNS`, default 5).

Requirements are those of the compatibility bench (Linux, cmake, a C
compiler, json-c headers, Go >= 1.23); `compat/run.sh` and `compat/bench.sh`
share `compat/build.sh`. ubusd runs on a private socket; nothing touches
other hosts.

## Methodology and caveats

- Both clients talk to the same builds of the daemon and the peer, which
  are started anew for every run of a client; the runs of the two clients
  alternate. The daemon, the peer and the clients share the machine, so
  absolute numbers include their scheduling; compare only within one run.
- Docker and qemu numbers are relative only: emulation distorts syscall
  and scheduling costs differently for Go and C. The C client is native
  code on whatever host runs the script, so do not mix emulated and native
  runs in one table.
- The comparison is of two client programs. Every call also crosses
  ubusd twice; its CPU use is not measured, so how much of a latency or
  rate is the daemon's is unknown.
- The two programs do not do the same work per call, to the disadvantage
  of ubusio: the Go client encodes the arguments from a map and decodes
  the reply into a table on every call (and builds object descriptions
  with signatures when listing), the C client sends a prepared message
  and does not parse what comes back. The differences include that.
- Memory is read when the load window is over, with the connections still
  open; it is not a peak. The C callers of `call_conc` are forks without
  exec, so their parent's share of common pages is missing from the PSS
  sum (one caller shows less than a separate idle process); the Go side
  runs 1, 8 and 64 callers in one process, so memory carries over from
  one count to the next. The size of either effect is not measured.
- In the `object` and `lookup_list` memory rows of the raw report the Go
  process also holds the server object or the 1000 registered objects,
  which the C side keeps in a forked process outside the figure. They do
  not compare the clients.
- `cold_exec` starts the process with `fork` and `execl` in C and with
  `os/exec` in Go. The C programs on the virtual machine use its glibc,
  not the musl of OpenWrt.
- ubusio is a client with a reader goroutine, a bounded worker pool and
  per-call accounting (memory budget, in-flight limit, context handling);
  libubus calls are synchronous in the caller's thread. The latency
  benchmarks use one caller, so they mostly show per-call overhead; the
  concurrent scenario gives ubusio goroutines on a shared runtime and
  libubus one process per caller, which is how C programs usually scale.
- The Go `object` scenario round-trips inside one process (client and
  server connection), the C one across two processes; the call path
  through ubusd is the same, scheduling differs.

## Results: physical router, MT7981

Stand: a router with MediaTek MT7981 (2 x Cortex-A53), OpenWrt 25.12.5
r33051, kernel 6.12.94, 1 GB RAM, its installed ubusd and libubus. The
router kept running its normal services (load average 0.26 before the
run); CPU frequency and governor are not exposed. Clients cross compiled
elsewhere from commit 5d5d9f4: Go 1.27.1 (`CGO_ENABLED=0`), C with the
OpenWrt gcc 14.3.0 musl toolchain.

```sh
ARCHS=arm64 PEER_ARCH=arm64 TOOLCHAIN=... SYSROOT=... compat/bundle.sh bundle
# copy bundle/arm64 to the router, then there:
RUNS=7 ACL_USER=nobody ./bench-on-target.sh
```

7 runs per scenario; each cell is the median [lowest - highest]. Memory is
only the approximate `VmRSS` (kernel without `CONFIG_PROC_PAGE_MONITOR`);
no PSS. Raw report:
[benchmarks-mt7981-2026-12-03.md](benchmarks-mt7981-2026-12-03.md). The
compatibility tests run by the same command passed (21, none skipped), as
did the unit tests.

| Metric | libubus | ubusio |
|---|---:|---:|
| Call latency p50, µs | 87.2 [86.6 - 150] | 331 [324 - 368] |
| Call latency p99, µs | 202 [178 - 395] | 695 [645 - 750] |
| Calls/sec, 1 client | 10 712 [10 110 - 10 896] | 2 760 [2 161 - 2 852] |
| Calls/sec, 8 clients | 16 078 [14 525 - 16 832] | 6 322 [3 170 - 6 576] |
| Calls/sec, 64 clients | 12 920 [12 622 - 14 258] | 8 187 [7 285 - 8 424] |
| Event throughput, send, events/s | 14 754 [13 623 - 15 048] | 3 704 [3 553 - 3 906] |
| Event throughput, receive, events/s | 14 501 [13 985 - 19 279] | 12 806 [10 019 - 19 971] |
| Idle VmRSS (approximate), KiB | 844 [760 - 848] | 3 544 [3 520 - 3 560] |
| VmRSS after load (approximate, summed), 1 client, KiB | 644 [612 - 684] | 8 480 [8 448 - 8 904] |
| VmRSS after load (approximate, summed), 8 clients, KiB | 5 184 [4 928 - 5 448] | 9 028 [8 856 - 9 100] |
| VmRSS after load (approximate, summed), 64 clients, KiB | 41 412 [39 304 - 43 980] | 10 336 [10 248 - 10 628] |
| Client CPU, 1 client: cores / µs per call | 0.32 [0.31 - 0.32] / 29.9 [29.2 - 30.5] | 0.83 [0.73 - 0.84] / 303 [295 - 338] |
| Client CPU, 8 clients: cores / µs per call | 0.58 [0.51 - 0.62] / 36.4 [35.1 - 37.0] | 1.05 [0.71 - 1.11] / 170 [157 - 225] |
| Client CPU, 64 clients: cores / µs per call | 0.61 [0.60 - 0.66] / 46.9 [46.5 - 47.5] | 1.18 [1.08 - 1.19] / 143 [141 - 148] |
| Cold start in a running process (connect, lookup, call), p50 / p99, µs | 601 [598 - 611] / 1 041 [934 - 1 385] | 1 505 [1 469 - 1 529] / 2 518 [2 278 - 5 759] |
| Cold start of a whole process, p50 / p99, µs | 2 882 [2 862 - 3 287] / 4 545 [3 770 - 9 782] | 7 788 [7 703 - 9 908] / 11 874 [9 881 - 27 513] |

On this router ubusio is well behind libubus in speed: p50 of a sequential
call is about 3.8 times higher, one caller makes about a quarter of the
calls, 8 callers 0.4 and 64 callers 0.6 of them, at 3 to 10 times the
client CPU per call. Sending events reaches about a quarter of the rate;
receiving is close, with overlapping ranges. Process start takes about 2.7
times as long. An idle client holds about 3.5 MiB against 0.8 MiB; with
64 callers, but not with 8, one Go process is smaller than as many C
processes. The
causes have not been profiled. The caveats above apply, including the
extra encoding work of the Go client.

## Results: virtual machine

Stand: a Linux virtual machine on an Apple silicon Mac; Debian 11, kernel
5.10.0-32-arm64, 4 virtual CPUs, Go 1.26.6, gcc 10.2.1. ubusd and the
libraries were built by `compat/build.sh` (`RelWithDebInfo`) from the
commits in `compat/versions.sh`; `benchc.c` with `-O2`. No other build ran
on the machine; load average 1.14 before and 1.56 after.

```sh
compat/build.sh "$WORK"
sudo env SKIP_BUILD=1 WORK="$WORK" BENCH_RUNS=7 compat/bench.sh > report.md
```

7 runs per scenario; each cell is the median [lowest - highest]. Library
code as in commit 3aa1e20 (no library code changed up to this report).
After the run the harness got the `VmRSS` fallback, its table script
moved to `compat/pivot.awk` (which reproduces these tables exactly from
the raw data), and the C client's `call_conc` no longer hangs when a
caller dies; none of that touches a timed loop. The complete report, with further payload sizes, object and
listing scenarios and static sizes:
[benchmarks-vm-2026-12-03.md](benchmarks-vm-2026-12-03.md).

### OpenWrt 21.02 (ubus 4fc532c8, libubox b14c4688)

| Metric | libubus | ubusio |
|---|---:|---:|
| Call latency p50, µs | 71.9 [71.0 - 78.6] | 89.6 [88.9 - 94.8] |
| Call latency p99, µs | 155 [152 - 701] | 203 [182 - 211] |
| Calls/sec, 1 client | 13 914 [13 292 - 14 678] | 10 982 [10 464 - 11 560] |
| Calls/sec, 8 clients | 100 610 [98 787 - 106 756] | 112 683 [98 715 - 113 860] |
| Calls/sec, 64 clients | 164 682 [161 722 - 167 239] | 183 561 [175 016 - 191 058] |
| Event throughput, send, events/s | 24 010 [23 591 - 24 241] | 23 963 [23 578 - 24 693] |
| Event throughput, receive, events/s | 22 958 [22 258 - 25 289] | 25 491 [25 295 - 28 236] |
| Idle RSS / PSS, KiB | 1 212 [1 124 - 1 292] / 257 [253 - 258] | 7 092 [7 084 - 7 096] / 7 088 [7 080 - 7 092] |
| RSS / PSS after load, 1 client, KiB | 1 116 [1 100 - 1 180] / 206 [204 - 209] | 10 004 [9 480 - 11 704] / 10 000 [9 476 - 11 700] |
| RSS / PSS after load, 8 clients, KiB | 8 892 [8 752 - 9 344] / 1 246 [1 220 - 1 254] | 11 116 [10 216 - 11 856] / 11 112 [10 212 - 11 852] |
| RSS / PSS after load, 64 clients, KiB | 71 268 [70 456 - 74 688] / 7 834 [7 769 - 8 040] | 13 012 [11 224 - 13 412] / 13 008 [11 220 - 13 408] |
| Client CPU, 1 client: cores / µs per call | 0.31 [0.31 - 0.32] / 22.3 [21.5 - 23.9] | 0.94 [0.93 - 0.96] / 85.8 [83.0 - 90.1] |
| Client CPU, 8 clients: cores / µs per call | 1.52 [1.49 - 1.53] / 15.1 [14.0 - 15.4] | 1.90 [1.82 - 1.90] / 16.8 [16.6 - 18.4] |
| Client CPU, 64 clients: cores / µs per call | 1.58 [1.58 - 1.59] / 9.59 [9.47 - 9.80] | 1.92 [1.91 - 1.93] / 10.4 [9.98 - 11.0] |
| Cold start in a running process (connect, lookup, call), p50 / p99, µs | 154 [152 - 157] / 187 [179 - 207] | 182 [145 - 185] / 253 [239 - 427] |
| Cold start of a whole process, p50 / p99, µs | 377 [375 - 387] / 465 [437 - 487] | 648 [589 - 652] / 769 [744 - 941] |

### OpenWrt 25.12 (ubus 24864e78, libubox 7dd12784)

| Metric | libubus | ubusio |
|---|---:|---:|
| Call latency p50, µs | 72.5 [71.7 - 97.4] | 91.7 [90.5 - 118] |
| Call latency p99, µs | 158 [154 - 162] | 204 [199 - 208] |
| Calls/sec, 1 client | 13 428 [10 256 - 14 140] | 10 873 [8 565 - 11 043] |
| Calls/sec, 8 clients | 104 524 [71 114 - 116 870] | 108 463 [58 256 - 113 145] |
| Calls/sec, 64 clients | 163 314 [100 232 - 168 200] | 185 951 [118 359 - 191 498] |
| Event throughput, send, events/s | 23 862 [19 465 - 24 302] | 23 989 [11 547 - 24 132] |
| Event throughput, receive, events/s | 22 716 [18 051 - 22 964] | 25 651 [19 360 - 25 836] |
| Idle RSS / PSS, KiB | 1 360 [1 360 - 1 388] / 296 [294 - 297] | 7 084 [5 028 - 7 092] / 7 080 [5 024 - 7 088] |
| RSS / PSS after load, 1 client, KiB | 1 364 [1 264 - 1 424] / 238 [233 - 242] | 11 576 [9 260 - 11 992] / 11 572 [9 256 - 11 988] |
| RSS / PSS after load, 8 clients, KiB | 10 372 [9 552 - 10 916] / 1 365 [1 335 - 1 411] | 11 628 [11 296 - 13 044] / 11 624 [11 292 - 13 040] |
| RSS / PSS after load, 64 clients, KiB | 83 588 [76 768 - 87 624] / 8 477 [8 378 - 8 779] | 13 308 [11 140 - 14 188] / 13 304 [11 136 - 14 184] |
| Client CPU, 1 client: cores / µs per call | 0.31 [0.31 - 0.31] / 22.9 [22.1 - 30.6] | 0.94 [0.93 - 0.98] / 85.3 [84.0 - 114] |
| Client CPU, 8 clients: cores / µs per call | 1.49 [1.43 - 1.53] / 14.2 [12.3 - 21.4] | 1.89 [1.81 - 1.90] / 17.6 [16.7 - 31.0] |
| Client CPU, 64 clients: cores / µs per call | 1.59 [1.58 - 1.59] / 9.73 [9.40 - 15.8] | 1.92 [1.89 - 1.92] / 10.2 [10.0 - 16.3] |
| Cold start in a running process (connect, lookup, call), p50 / p99, µs | 163 [159 - 214] / 202 [189 - 252] | 188 [178 - 247] / 254 [242 - 484] |
| Cold start of a whole process, p50 / p99, µs | 421 [419 - 625] / 522 [502 - 776] | 663 [656 - 940] / 811 [777 - 1 080] |

### Reading the numbers

- One sequential caller: ubusio is slower (p50 about 1.25 times libubus,
  p99 about 1.3 times) and spends 3.7 to 3.8 times the client CPU per call.
- 8 and 64 callers: the medians of ubusio are 4 to 14 percent higher, but
  this compares one multi-threaded process with 8 or 64 single-threaded
  ones, it uses more CPU (about 1.9 against 1.5 to 1.6 CPUs), and the
  ranges of the runs overlap except for 64 callers on 21.02.
- Memory: an idle ubusio client needs about 7 MiB against 0.2 to 0.3 MiB
  PSS for libubus. With 64 callers the one Go process stays around 13 MiB
  PSS, 64 C processes together around 8 MiB PSS.
- Large messages cost the ubusio client more: for 64 KiB `echo` calls
  (large request and reply) and for listing 1000 objects its p50 is 1.5
  to 1.8 times that of libubus (raw report; the work per call differs,
  see above).
- Some runs are far from the median (see the ranges, especially on 25.12
  and in p99 of 64 KiB calls); the cause was not investigated.

## Not measured

- **Other hardware**: the measurements of this document are of one MT7981
  router with OpenWrt 25.12.5 and no other device. Later measurements on
  an ARMv7 board with OpenWrt 21.02.2 are in
  [performance-results.md](performance-results.md). No MIPS board.
- PSS on hardware; CPU frequency during the runs.
- CPU use of ubusd and of the test peer; power; behaviour under memory
  pressure; amd64 performance.
- File descriptor passing and the monitor interface.

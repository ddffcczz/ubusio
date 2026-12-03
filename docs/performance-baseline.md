# Performance baseline: before the changes of fixes 1-3

Status (2026-12-04): measurements of the code as it was before the
performance changes, taken on two physical boards. The changes had
already been written when the profiles marked "added" below were taken;
they were taken with binaries built from the earlier code. The comparison with
the code after the changes is in
[performance-results.md](performance-results.md).

## Stands

| | MT7981 router | Orange Pi Zero |
|---|---|---|
| CPU | 2 x Cortex-A53 | Allwinner H2+, 4 x Cortex-A7, 816 MHz |
| System | OpenWrt 25.12.5 r33051, kernel 6.12.94 | OpenWrt 21.02.2 r16495, kernel 5.4.238 |
| Client commit | 5d5d9f4 | 5d5d9f4 |
| Go | 1.27.1, `CGO_ENABLED=0`, `GOARCH=arm64`, `-ldflags='-s -w'` | 1.27.1, `CGO_ENABLED=0`, `GOARCH=arm GOARM=7`, `-ldflags='-s -w'` |
| C programs | OpenWrt gcc 14.3.0, musl; benchc `-O2`, peer `-O1` | OpenWrt gcc 8.4.0, musl; benchc `-O2`, peer `-O1` |
| Command | `RUNS=7 ACL_USER=nobody ./bench-on-target.sh` | the same |
| Raw report | [benchmarks-mt7981-2026-12-03.md](benchmarks-mt7981-2026-12-03.md) | [benchmarks-orange-2026-12-04.md](benchmarks-orange-2026-12-04.md) |

Both runs use a private ubusd of the system on a socket of its own. The
unit tests and the 21 compatibility scenarios passed on both boards, with
none failed or skipped.

## Main figures

Median [lowest - highest] of 7 runs.

| Metric | MT7981 libubus | MT7981 ubusio | Orange libubus | Orange ubusio |
|---|---:|---:|---:|---:|
| Call p50, µs | 87.2 [86.6 - 150] | 331 [324 - 368] | 179 [170 - 228] | 445 [406 - 468] |
| Call p99, µs | 202 [178 - 395] | 695 [645 - 750] | 244 [191 - 256] | 748 [560 - 943] |
| Calls/s, 1 client | 10 712 [10 110 - 10 896] | 2 760 [2 161 - 2 852] | 5 817 [5 757 - 5 881] | 2 165 [1 945 - 2 276] |
| Calls/s, 8 clients | 16 078 [14 525 - 16 832] | 6 322 [3 170 - 6 576] | 12 619 [12 107 - 14 128] | 6 817 [6 549 - 7 220] |
| Calls/s, 64 clients | 12 920 [12 622 - 14 258] | 8 187 [7 285 - 8 424] | 10 378 [9 396 - 13 283] | 6 841 [6 205 - 7 302] |
| Client CPU µs/call, 1 client | 29.9 [29.2 - 30.5] | 303 [295 - 338] | 56.3 [55.3 - 58.5] | 578 [557 - 616] |
| Client CPU µs/call, 64 clients | 46.9 [46.5 - 47.5] | 143 [141 - 148] | 74.0 [69.8 - 75.1] | 359 [348 - 377] |
| Events send/s | 14 754 [13 623 - 15 048] | 3 704 [3 553 - 3 906] | 9 315 [9 301 - 9 521] | 2 999 [2 510 - 3 071] |
| Events receive/s | 14 501 [13 985 - 19 279] | 12 806 [10 019 - 19 971] | 9 241 [9 214 - 9 339] | 6 692 [6 271 - 9 598] |

## Where the CPU goes (MT7981, sequential small call)

Measured earlier with a raw protocol client in Go as a ladder (medians of
3 rounds, GOMAXPROCS 2):

| Variant | p50 µs | CPU µs/call | voluntary switches/call | allocations/call |
|---|---:|---:|---:|---:|
| blocking socket, one locked thread | 84 | 30 | 2.3 | 3 |
| `net.UnixConn`, write and read in one goroutine | 121 | 73 | 3.3 | 3 |
| `net.UnixConn`, reader goroutine and channel | 144 | 105 | 5.4 | 3 |
| ubusio `Call` | 351 | 319 | 7.1 - 7.6 | 39 |

The first row matches libubus: the language is not the limit. Further
findings of the same investigation:

- Syscalls per call: 1 write, 3 `recvmsg` (two headers and one EAGAIN)
  and 2 reads of bodies; libubus: 1 `sendmsg`, 1 `ppoll`, 4 `recvmsg`.
  The netpoller adds one wake-up for writability per call.
- Without the default request timeout as a context: 307 µs p50, 276 µs
  CPU against 337 / 304; without the write deadline and its
  `context.AfterFunc`: 331 / 290; without both: 292 / 250.
- GOMAXPROCS 1 instead of 2: p50 337 -> 257 µs, CPU 304 -> 233 µs.
- Garbage collection is not a cause for small calls: `GOGC=400` or `off`
  changes nothing, pauses are below 0.5 µs per call. Encoding the
  arguments from a map (1.3 µs) and decoding the reply (0.8 µs) are about
  1 % of the gap.
- 64 KiB calls: the byte loop looking for NUL in decoding was 13.5 % of
  the CPU profile.

## Added profiles

A profiling harness outside the repository calls `echo` of
`compat/peer.c` through a private ubusd with `runtime/pprof` allocation
(rate 1), CPU, block (rate 1) and mutex (fraction 1) profiles and
`runtime/trace`. Nothing of it is in the library. Plain runs, 3 each:

| | 1 caller | 8 callers | 64 callers |
|---|---:|---:|---:|
| calls/s | 2 261 - 2 654 | 6 934 - 7 326 | 9 168 - 10 505 |
| client CPU µs/call | 308 - 336 | 144 - 152 | 104 - 111 |

One caller: p50 341 - 369 µs, 39.2 allocations and 2.6 KB per call, 0.6
collections per 1000 calls.

### Allocations per call, by area

| Area | objects | bytes |
|---|---:|---:|
| contexts and timers | 9.0 | 770 |
| socket receive (sockaddr of every `recvmsg`, message bodies) | 8.0 | 426 |
| closures of `Call`, `invoke`, `do`, `write` | 7.1 | 319 |
| response delivery (message, queue) | 4.1 | 472 |
| pending request (admission, registration, matching) | 4.0 | 240 |
| request encoding (blobmsg, frame) | 3.9 | 311 |
| reply decoding (blobmsg) | 2.0 | 48 |
| total | 38.3 | 2 615 |

### CPU samples per call, µs

The profiler accounts for less than `getrusage` does (205 of about 320 µs
at 1 caller, 85 of about 107 at 64), so these are proportions, not exact
costs. Rows overlap.

| | 1 caller | 64 callers |
|---|---:|---:|
| all samples | 205 | 85 |
| scheduler looking for work (`findRunnable`) | 49 | 2.5 |
| system calls (flat) | 42 | 19 |
| futex | 22 | 0 |
| delivery of replies by the reader | 22 | 4.5 |
| memory allocation (`mallocgc`) | 20 | 13 |
| contexts (`WithDeadlineCause`, `AfterFunc`) | 14 | 10 |
| encoding the arguments (`blobmsg.Marshal`) | 9 | 3.5 |
| registering and removing the pending request | 5.5 | 1.5 |
| admission and in-flight slot | 4 | 2.5 |
| decoding the reply | 3.5 | 2.5 |
| garbage collector mark workers | 1.5 | 3.5 |
| copying memory (`memmove`, flat) | 0.5 | 0 |

### Waiting

Block and mutex profiles; times are summed over goroutines per call, not
CPU.

| | 1 caller | 8 callers | 64 callers |
|---|---:|---:|---:|
| caller waiting for the reply, µs | 188 | 718 | 3 892 |
| waiting for the write lock (writer queue), µs | 0 | 49 | 287 |
| contention on mutexes, all, µs | 0.2 | 9.1 | 47 |
| - registering the pending request | 0 | 2.3 | 16 |
| - admission | 0 | 0.5 | 13 |
| - removing the pending request | 0 | 2.2 | 10 |

### Scheduling (`runtime/trace`, 500 calls; tracing slows the calls)

| per call | 1 caller | 8 callers |
|---|---:|---:|
| the reader is woken | 1.16 | 0.21 |
| a caller is woken | 1.20 | 1.53 |
| system calls of the reader | 5.2 | 4.2 |
| an idle P starts running | 3.8 | 0.5 |
| median / p90 time a woken caller waits to run, µs | 40 / 66 | 138 / 534 |
| median / p90 time the woken reader waits to run, µs | 1.6 / 2.4 | 1.8 / 127 |

### Copies of the data of a small call

From the code. Request: the arguments are encoded into a buffer, copied
into the frame and copied to the kernel by `write`. Reply (DATA and
STATUS): header and body are received from the kernel into their own
buffers, and decoding copies names and strings into Go values. Copying is
not a visible cost for small calls (see `memmove` above); for 64 KiB
calls the earlier investigation saw about 6 % in `memmove` and 289 KB
allocated per call against 147 KB of the raw client.

## Not measured

- No profiles on the Orange Pi; its figures above are the benchmark only.
- CPU of ubusd and of the peer; hardware performance counters.

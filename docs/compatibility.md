# Compatibility notes

Reference versions (upstream git commits as packaged by the releases):

| Release | ubus | libubox |
|---|---|---|
| OpenWrt 21.02.2 | `4fc532c8` (2021-06-30) | `b14c4688` (2021-05-16) |
| OpenWrt 25.12.5 | `24864e78` (2026-06-28) | `7dd12784` (2026-06-19) |

## Protocol and daemon behaviour

| Feature | 21.02.2 | 25.12.5 | Library behaviour |
|---|---|---|---|
| Default socket | `/var/run/ubus/ubus.sock` | `/var/run/ubus/ubus.sock` | Default path; falls back to `/var/run/ubus.sock` (path used up to 19.07; moved upstream in 2020-10) |
| Message header (version, type, seq, peer) | identical | identical | — |
| Message types HELLO … MONITOR (0–11) | identical | identical | MONITOR messages are received by `Conn.Monitor` |
| Monitor (`add`/`remove` on system object 3, reports with attribute ids 0–5), root only | identical | identical | `Conn.Monitor`, see [monitor.md](monitor.md); per-monitor counter is 32-bit in 21.02, 16-bit later (header field is 16-bit) |
| Attributes STATUS … GROUP (1–13) | identical | identical | USER/GROUP are optional on input |
| Caller user/group in INVOKE | sent by ubusd | sent by ubusd | exposed to handlers when present |
| Status codes 0–10 | yes | yes | typed errors |
| Status codes 11–13 (NO_MEMORY, PARSE_ERROR, SYSTEM_ERROR) | no | yes | unknown codes map to a generic status error; codes sent by our handlers are configurable |
| File descriptors (SCM_RIGHTS, one per message, with INVOKE and STATUS only) | identical; daemon/client cleanup of unowned descriptors is less thorough in 21.02 | identical | `Conn.CallFD`, `Request.TakeFD`/`SetReplyFD`, see [fd.md](fd.md) |
| Channels (client id 1, fd-passed peer sockets) | no | libubus only | not used |
| Max message size | 1 MiB (`blob_pad_len`) | 1 MiB | checked before send |
| Client tx queue limit | 1 MiB, header bytes not counted | 1 MiB incl. headers | messages beyond it are dropped silently by ubusd; requests rely on context deadlines |
| Lookup reply queuing | no: all replies enqueued at once | yes: resumed as the queue drains | full listings on large systems may lose replies on 21.02; prefer prefix lookups, always use deadlines |
| Empty event pattern / event register or send without data | memory-safety bugs in ubusd | rejected | never sent: validated client-side |
| ACL matching | user/group names, primary group only | uid/gid, supplementary groups | no client-side assumptions |
| ACL check for wildcard `*` listen | not checked | checked | — |
| `ubus.object.add` / `ubus.object.remove` events | yes | yes | used to (re)subscribe by path when the target object appears |
| auto-subscribe | no | libubus only (client-side, built on the events above) | implemented in the library, works with both daemons |

## blobmsg

The type set is identical in both libubox versions: UNSPEC, ARRAY, TABLE,
STRING, INT64, INT32, INT16, INT8 (= BOOL), DOUBLE. Differences between
the two versions are limited to C API helpers and signedness of getters.

## Go toolchain

The 21.02 package feed ships Go 1.18 at most (`lang/golang`), the module
requires Go 1.26. The library is pure Go: build on the host with Go
1.26 or newer and `CGO_ENABLED=0`, e.g.

```sh
CGO_ENABLED=0 GOOS=linux GOARCH=arm GOARM=7 go build ./cmd/yourtool
CGO_ENABLED=0 GOOS=linux GOARCH=mipsle GOMIPS=softfloat go build ./cmd/yourtool
```

The resulting static binaries do not depend on the router SDK, libc or
libubus. Kernel requirements of the Go runtime (Linux >= 3.2 since Go
1.24) are met by both releases (kernel 5.4 and 6.x).

## Verification of v0.2.2

Library code and tests of commit 7cf8f9c.

Physical hardware: an MT7981 router with OpenWrt 25.12.5 (arm64) and an
Orange Pi Zero with OpenWrt 21.02.2 (ARMv7), against private instances of
the `ubusd` of the board: compatibility tests with the C peer and the ACL
user, stress duration 2 minutes, 23/0/0 on each; unit tests of
`internal/blob`, `blobmsg` and the root package against the in-process
stand-in, 4/0/0, 110/0/0 and 362/0/0 on each. No race detector on the
boards.

Virtual machine (Debian 11, kernel 5.10, arm64, Go 1.26.6), with `ubusd`
and libubus built from the 21.02 and 25.12 commits: compatibility tests
with the C peer and the ACL user, stress duration 1 minute,
passed/failed/skipped 23/0/0 for each release, plain and with the race
detector; `TestCompatSubscribeStalledUbusd` ten times with the race
detector for each; unit tests of all packages with the race detector,
`-cpu=1,4`. All passed, no race reported.

The three fixes of this release were also checked on both boards and
against both `ubusd` builds of the virtual machine (there with the race
detector) with one-off tests that are not part of the repository, run on
v0.2.1 and on 7cf8f9c:

| Check | v0.2.1 | 7cf8f9c |
|---|---|---|
| `Unsubscribe` with an ended context, subscribe again, 50 times by path and 50 by id | failed everywhere: `NotifyWait` did not return | one delivery every time |
| object removed during `Watch` and added again, for up to 60 s | subscription lost 5 times in 47 tries (MT7981), 38 (Orange Pi), 24 (VM, 25.12) and 84 (VM, 21.02) | none lost in 15057, 14155, 16090 and 15246 tries |
| `NotifyWait` to a libubus client subscribed twice | not back after 5 s | one result with both replies |

Build host (macOS, arm64): `scripts/ci.sh` passed on 858690f, which has
the same Go code and scripts (race detector, coverage of the root package
93.1%, `blobmsg` 86.2%, `internal/blob` 95.0%, lifecycle stress,
cross-builds). `scripts/apidiff.sh v0.2.1` reports no change of the
exported API. GitHub Actions: `ci`, `golangci-lint`, `codeql` and
`scorecard` succeeded on 7cf8f9c.

10 minute stress runs on the same boards, one test after another, private
`ubusd` instances, no race detector:

| Test, 10 minutes | MT7981 router | Orange Pi Zero |
|---|---|---|
| `TestLifecycleStress` | passed, 2 664 rounds | passed, 2 640 rounds |
| `TestStateTransitionsStress` | passed, 4 774 rounds | passed, 4 414 rounds |
| `TestCompatLifecycleStress` | passed: 417 rounds, 209 restarts of ubusd, 73 546 calls answered, 2 114 failed with an expected error | passed: 395 rounds, 198 restarts, 64 407 answered, 2 409 failed |
| Descriptors / goroutines after it (after the first round) | 7 / 2 (7 / 2) | 7 / 2 (7 / 2) |

Benchmarks on the two boards, measured after the release:
[benchmarks-v0.2.2.md](benchmarks-v0.2.2.md).

Not run for v0.2.2: emulation and 10 minute stress runs on the virtual
machine.

## Verification of v0.2.1

Library code and tests of commit c0ba7cb.

Virtual machine (Debian 11, kernel 5.10, arm64, Go 1.26.6), with `ubusd`
and libubus built from the 21.02 and 25.12 commits: compatibility tests
with the C peer and the ACL user, stress duration 1 minute,
passed/failed/skipped 23/0/0 for each release, plain and with the race
detector; `TestCompatSubscribeStalledUbusd` (subscriptions and timeouts
against a stopped `ubusd`) ten times with the race detector for each; unit
tests of all packages with the race detector, `-cpu=1,4`. All passed, no
race reported.

Build host (macOS, arm64, Go 1.27.1): `scripts/ci.sh` passed (race
detector, coverage of the root package 92.5%, `blobmsg` 86.2%,
`internal/blob` 95.0%, 20 s lifecycle stress, cross-builds).
`scripts/apidiff.sh v0.2.0` reports no change of the exported API.

Not run for v0.2.1: physical hardware, emulation, 10 minute stress runs,
benchmarks and GitHub Actions. The results below are those of v0.2.0.

## Verification of v0.2.0

Library code of commit 76955b3. The commits after it change tests and
documentation only: unit tests and the virtual machine runs were repeated
at 36f2d92, which has those test changes; the compatibility and 10 minute
stress runs on the boards and the emulation under qemu-user are those of
76955b3. Test binaries were built on a build host
with `CGO_ENABLED=0` and run with `compat/run-on-target.sh`; the C peer
was built against the libubus of the target's release. Counts are
passed/failed/skipped.

### Physical hardware

| Test | MT7981 router, OpenWrt 25.12.5, arm64 | Orange Pi Zero, OpenWrt 21.02.2, ARMv7 |
|---|---|---|
| Compatibility, with C peer and ACL user | 22/0/0 | 22/0/0 |
| Unit: `internal/blob`, `blobmsg` | 4/0/0, 110/0/0 | 4/0/0, 110/0/0 |
| Unit: root package | 274/0/0 | 274/0/0 |
| `TestLifecycleStress`, 10 minutes | passed, 2 678 rounds | passed, 2 689 rounds |
| `TestStateTransitionsStress`, 10 minutes | passed, 4 830 rounds | passed, 4 475 rounds |
| `TestCompatLifecycleStress`, 10 minutes | passed: 403 rounds, 202 restarts of ubusd, 68 277 calls answered, 2 169 failed with an expected error | passed: 397 rounds, 199 restarts, 65 203 answered, 2 117 failed |
| Descriptors / goroutines after it (after the first round) | 7 / 2 (7 / 2) | 7 / 2 (7 / 2) |

Compatibility runs against private instances of the `ubusd` of the board,
unit tests against the in-process stand-in. The unit rows are of 36f2d92;
the binary of 76955b3 skipped 3 subtests on the Orange Pi for lack of
`/dev/fd` (changed in 94e04df, a test only). No run with the race
detector on the boards.

### Virtual machine: Debian 11, kernel 5.10, arm64, 4 CPUs, Go 1.26.6

`ubusd`, ubus CLI and libubus built from the 21.02 and 25.12 commits, at
commit 36f2d92: compatibility tests 22/0/0 for each, plain and with the
race detector; unit tests of all packages with the race detector,
`-count=3 -cpu=1,4`; 3 minute `TestStateTransitionsStress` (1 378 rounds)
and `TestLifecycleStress` (745 rounds) with the race detector. All passed,
no race reported.

An earlier run, at 76955b3, failed in `TestWriteAfterBlockedWrite`: its
deadlines were too tight for the race detector on several CPUs (it failed
in about a third of repeated runs). 5832c97 changes that test only.

### Emulation: x86-64 under qemu-user 7.2 (not amd64 hardware)

On the same virtual machine, against its arm64 `ubusd` and C peer:
compatibility 22/0/0 for each release; unit 4/0/0, 110/0/0 and 272/0/2
(qemu does not report truncated ancillary data, so the two tests of a
lost descriptor skip; they ran on both boards); 3 minute
`TestStateTransitionsStress` (1 306 rounds) and `TestLifecycleStress`
(836 rounds) passed; peak resident size of the test processes 70 MB. No
race detector.

Peak resident size, kB, of the root package tests, without the race
detector. Native runs are of 36f2d92, emulated ones of 76955b3:

| Run | arm64 VM | MT7981 | Orange Pi Zero | qemu-user 7.2 | qemu-user 5.2 |
|---|---:|---:|---:|---:|---|
| whole suite | 29 984 | 23 424 | 21 416 | 67 108 | crashed 3 of 4 runs, 1 run grew past a 1.5 GB limit |
| `TestCallTimeoutAndLateReply` x500 | 14 580 | 11 668 | 11 132 | 49 492 | crashed 3 of 3 runs |

On the virtual machine each test was also run alone; the largest peak was
24 MB.

qemu-user 5.2 (the one of Debian 11) cannot run these Go binaries: it
ends them with runtime errors such as "found pointer to free object". On
the same machine the tests of the Go standard library packages `sync` and
`encoding/json`, built for amd64, failed in 3 of 3 runs each under it
(`context` passed). Once the process of the root package tests grew until
the system ran out of memory, during `TestCallTimeoutAndLateReply`;
repeated under a limit, a run grew past it with the Go heap, as reported
by the runtime, never above 10 MB. The same test neither grows natively
nor under qemu-user 7.2, so the growth is attributed to the emulator; its
mechanism was not examined.

### Emulation: x86-64 macOS binaries under Rosetta (not amd64 hardware)

At commit 36f2d92, Go 1.27.1 with `GOARCH=amd64`: unit tests of all
packages with the race detector, `-cpu=1,4`, and 3 minute
`TestLifecycleStress` (702 rounds) and `TestStateTransitionsStress`
(1 490 rounds) passed, no race reported. Against the in-process stand-in
only; macOS uses the unbuffered receive path.

### Restart of the system ubusd and reboot (both boards)

A program using the public API (an object, a listener, a subscriber, a
monitor and a client calling every 500 ms) ran against the system ubusd
while it was killed twice and restarted by procd.

| | MT7981 router | Orange Pi Zero |
|---|---|---|
| Connections re-established after each kill | in about 1.4 s | in about 1.4 s |
| Registrations restored without error; events, notifications and monitor reports arriving again | yes | yes |
| Calls to the program's own object, ok / failed | 293 / 1 | 292 / 1 |
| Calls to `system board`, ok / failed | 292 / 2 | 291 / 2 |
| Goroutines / descriptors while running, after `Shutdown` | 21 / 9, 3 / 6 | 21 / 9, 3 / 6 |

The failed calls were made right after a reconnect, before the called
object had been registered again ("not found"). Other services of the
firmware did not register again after the restart (131 objects before, 83
after on the router; 46 and 36 on the Orange Pi, the program's own
included in the later counts): that is their
behaviour, not the library's, and an application cannot rely on them
coming back. In each run one event fewer arrived than was sent
successfully, and on the Orange Pi also one notification fewer: nothing
guarantees delivery while registrations are being restored (the lost
messages were not traced). After a reboot the object lists were as before, and the
program ran 30 s without a failed call on both boards. The library itself
was not running across the reboot.

### Not run

amd64 hardware and an x86-64 `ubusd` (not available for this release);
mips and mipsle (cross-compiled and vetted only); a Go 1.23 toolchain
(`go vet` with a newer one checks that no newer standard library API is
used).

### GitHub Actions

[Run 47286895092](https://github.com/ddffcczz/ubusio/actions/runs/47286895092)
of the `ci` workflow succeeded on d7b2e56, the commit tagged v0.2.0:
`scripts/ci.sh` on `ubuntu-latest` (gofmt, vet, unit tests with the race
detector against the in-process stand-in, coverage minimums, a short
lifecycle stress and cross-builds).

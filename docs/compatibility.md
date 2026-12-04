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
requires Go 1.23. The library is pure Go: build on the host with any Go
>= 1.23 and `CGO_ENABLED=0`, e.g.

```sh
CGO_ENABLED=0 GOOS=linux GOARCH=arm GOARM=7 go build ./cmd/yourtool
CGO_ENABLED=0 GOOS=linux GOARCH=mipsle GOMIPS=softfloat go build ./cmd/yourtool
```

The resulting static binaries do not depend on the router SDK, libc or
libubus. Kernel requirements of the Go runtime (Linux >= 3.2 since Go
1.24) are met by both releases (kernel 5.4 and 6.x).

## Verification of v0.2.0

Library code of commit 76955b3. Test binaries were built on a build host
with `CGO_ENABLED=0` and run with `compat/run-on-target.sh`; the C peer
was built against the libubus of the target's release. Counts are
passed/failed/skipped.

### Physical hardware

| Test | MT7981 router, OpenWrt 25.12.5, arm64 | Orange Pi Zero, OpenWrt 21.02.2, ARMv7 |
|---|---|---|
| Compatibility, with C peer and ACL user | 22/0/0 | 22/0/0 |
| Unit: `internal/blob`, `blobmsg` | 4/0/0, 110/0/0 | 4/0/0, 110/0/0 |
| Unit: root package | 274/0/0 | 274/0/0 (see below) |
| `TestLifecycleStress`, 10 minutes | passed, 2 678 rounds | passed, 2 689 rounds |
| `TestStateTransitionsStress`, 10 minutes | passed, 4 830 rounds | passed, 4 475 rounds |
| `TestCompatLifecycleStress`, 10 minutes | passed: 403 rounds, 202 restarts of ubusd, 68 277 calls answered, 2 169 failed with an expected error | passed: 397 rounds, 199 restarts, 65 203 answered, 2 117 failed |
| Descriptors / goroutines after it (after the first round) | 7 / 2 (7 / 2) | 7 / 2 (7 / 2) |

All against private instances of the `ubusd` of the board. The Orange
root package suite is the one of commit 94e04df, which only changes how a
test counts open descriptors (the earlier binary skipped 3 subtests there
for lack of `/dev/fd`). No run with the race detector on the boards.

### Virtual machine: Debian 11, kernel 5.10, arm64, 4 CPUs, Go 1.26.6

`ubusd`, ubus CLI and libubus built from the 21.02 and 25.12 commits:
compatibility tests 22/0/0 for each, plain and with the race detector;
3 minute `TestStateTransitionsStress` (1 427 rounds) and
`TestLifecycleStress` (736 rounds) with the race detector passed, no race
reported. Unit tests of all packages with
the race detector, `-count=3 -cpu=1,4`, passed at commit 5832c97. That
commit changes only `TestWriteAfterBlockedWrite`, whose deadlines were too
tight for the race detector on several CPUs (it failed there in about a
third of the runs).

### Emulation: x86-64 under qemu-user 7.2 (not amd64 hardware)

On the same virtual machine, against its arm64 `ubusd` and C peer:
compatibility 22/0/0 for each release; unit 4/0/0, 110/0/0 and 272/0/2
(qemu does not report truncated ancillary data, so the two tests of a
lost descriptor skip; they ran on both boards); 3 minute
`TestStateTransitionsStress` (1 306 rounds) and `TestLifecycleStress`
(836 rounds) passed; peak resident size of the test processes 70 MB. No
race detector.

Peak resident size, kB, of the root package tests, same source:

| Run | arm64 VM | MT7981 | Orange Pi Zero | qemu-user 7.2 | qemu-user 5.2 |
|---|---:|---:|---:|---:|---|
| whole suite | 28 944 | 23 588 | 23 408 | 67 108 | crashed 3 of 4 runs, 1 run grew past a 1.5 GB limit |
| `TestCallTimeoutAndLateReply` x500 | 14 936 | 11 924 | 11 112 | 49 492 | crashed 3 of 3 runs |

qemu-user 5.2 (the one of Debian 11) cannot run these Go binaries: it
ends them with runtime errors such as "found pointer to free object", as
it does tests of the Go standard library. Once its process grew until the
system ran out of memory, during `TestCallTimeoutAndLateReply`; repeated
under a limit, the same happened with the Go heap, as reported by the
runtime, never above 10 MB. The same test neither grows natively nor
under qemu-user 7.2, so the growth is attributed to the emulator; its
mechanism was not examined.

### Emulation: x86-64 macOS binaries under Rosetta (not amd64 hardware)

Unit tests of all packages with the race detector, `-cpu=1,4`, and 3
minute `TestLifecycleStress` (682 rounds) and `TestStateTransitionsStress`
(1 444 rounds) passed, no race reported. Against the in-process stand-in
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
coming back. After a reboot the object lists were as before, and the
program ran 30 s without a failed call on both boards. The library itself
was not running across the reboot.

### Not run

amd64 hardware and an x86-64 `ubusd` (not available for this release);
mips and mipsle (cross-compiled and vetted only); a Go 1.23 toolchain
(`go vet` with a newer one checks that no newer standard library API is
used); GitHub Actions on these commits (it runs after they are
pushed).

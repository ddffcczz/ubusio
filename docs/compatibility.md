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

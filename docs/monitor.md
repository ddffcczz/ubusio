# The ubus monitor interface

How `ubus monitor` works on the wire and what `Conn.Monitor` implements.
Sources: ubus `ubusd_monitor.c`, `ubusd.c` (`ubus_msg_send`),
`ubusd_main.c` (receive path), `ubusmsg.h`, `libubus.c`
(`ubus_process_msg`), `libubus-req.c` (`__ubus_monitor`) and `cli.c`
(`ubus_cli_monitor_cb`), at the commits listed in
[compatibility.md](compatibility.md). The monitor code is identical in
both (`4fc532c8`, `24864e78`), except that the per-monitor counter is
`uint32_t` in 21.02 and `uint16_t` later; the header field is 16 bits
either way.

## Registration

`UBUS_MSG_MONITOR` (11) is a message type that only ubusd sends. A
client enables it by an ordinary INVOKE of method `add` on the built-in
object id 3 (`UBUS_SYSTEM_OBJECT_MONITOR`; 1 is the event object, 2 the
ACL object), with an empty DATA attribute (libubus sends one; ubusd does
not need it). Method `remove` disables it. The reply is a STATUS:

| Status | Cause |
|---|---|
| `OK` | monitoring (re)enabled; a repeated `add` replaces the registration |
| `PERMISSION_DENIED` | the client is not root: `cl->uid != 0 \|\| cl->gid != 0`, taken from `SO_PEERCRED` of the socket. ACL files do not grant it. |
| `METHOD_NOT_FOUND` | any other method |

There is one registration per client; ubusd drops it when the client
disconnects. Registrations are not shared, so a second consumer on the
same connection would be stopped by the first one's `remove`:
`Conn.Monitor` therefore allows one active monitor per connection
(`ErrMonitorActive`).

## What ubusd sends

For every message it receives from a client (before processing it, so
before validation) and every message it sends to a client
(`ubus_msg_send`, including HELLO and STATUS replies, but not MONITOR
messages themselves), ubusd sends each monitor a MONITOR message. Header:
type 11, peer 0, `seq` = a counter kept per monitor, incremented for each
report, so a gap means the report was dropped (ubusd drops messages for a
client whose output queue exceeds its limit, silently). Attributes
(`enum ubus_monitor_attr`, ids start at **0**, unlike `ubus_msg_attr`):

| id | Name | Type | Content |
|---|---|---|---|
| 0 | `CLIENT` | int32 | id of the client whose connection carried the message |
| 1 | `PEER` | int32 | `peer` of the message header |
| 2 | `SEND` | int8 | 1 = ubusd sent it to the client, 0 = ubusd received it |
| 3 | `SEQ` | int32 | `seq` of the message header |
| 4 | `TYPE` | int32 | message type (0..10) |
| 5 | `DATA` | nested | the attribute block of the original message, verbatim (ids of `ubus_msg_attr`), empty for HELLO |

The registering client sees its own traffic too, for example the STATUS
reply to `add`, which is reported right before the reply itself, and
everything it later sends or receives. The `add` request is not
reported (the monitor is not yet registered when it arrives).
The content of DATA is whatever the sender put on the wire: ubusd does
not validate it before reporting, so it can be malformed.
Every call argument and reply on the bus is visible to a monitor.

## Library behaviour

- `Conn.Monitor(ctx, handler, opts...)` registers, `Monitor.Close`
  removes. Registration is restored after a reconnect (kind `"monitor"`
  in `RestoreStatus`); the sequence tracking restarts with it.
- Reports are decoded in the handler worker, delivered one at a time in
  order, through the same bounded queue and memory budget as event
  listeners. Local drops: `Monitor.Dropped`, `Stats.DroppedMonitorMessages`.
  Reports lost by ubusd: `Monitor.Missed` (sequence gaps).
- Reports waiting for the handler use at most a quarter of the connection's
  memory budget, raised to hold one maximum-size message (1 MiB + 64 KiB)
  if that is at most half of the budget; with a budget under about 2.1 MiB
  the largest reports are therefore dropped. The rest are
  dropped and counted, so a flood of monitored traffic leaves room for
  calls. A monitor still shares the reader and the worker pool with the
  connection's other work: use a dedicated `Conn` for it. A panic in the
  handler is recovered and the report dropped.
- Reports wrap messages of other clients, so a report of up to ubusd's
  1 MiB limit is accepted whatever `WithMaxMessageSize` says (only for
  MONITOR messages). Decoding of its content is still bounded by that
  option: the event then carries `Err`.
- A registration whose reply is lost (timeout, cancelled context, broken
  connection) is taken back with a best-effort `remove`.
- Malformed reports (wrong attribute sizes, missing mandatory
  attributes) are ignored. A malformed original message is delivered
  with `MonitorEvent.Err` set and the bytes in `Raw`.
- Filters (`MonitorTypes`, `MonitorOnly`, `MonitorExcludeSelf`) run on
  the client: ubusd has no server-side filter.
- Only unprivileged clients get `StatusPermissionDenied`; run as root.

## Verification state

Implemented against the sources above and tested with the in-process
stand-in (`internal/fakeubusd`), which emulates the report format. The
`TestCompatMonitor` scenario of the compatibility bench passes against the
real ubusd of OpenWrt 25.12.5 on an arm64 router, of 21.02.2 on an ARMv7
board, and of 21.02 and 25.12 on an arm64 virtual machine.

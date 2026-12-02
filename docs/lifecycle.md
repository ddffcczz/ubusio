# Connection and registration lifecycle

## States

A connection has two independent states.

- Life: **Open -> Draining -> Closed.** Only the first `Shutdown` enters
  Draining; `Close` and the end of a drain enter Closed.
- Link: **Down -> Connecting -> Up.** Only one attempt runs at a time and
  only while Open; a new session is installed only while Open; only the
  session's reader takes the link down.

Three contexts follow from this: dialing, restoring, repairing,
reconnect timers and resubscribing end when Shutdown starts; the socket
(reader, reply writer) and the handlers' context end only when the
connection closes.

## Conn.Close

Immediate teardown. It never waits for user handlers, so it is safe to
call from inside any handler (method, event, notification, monitor,
`OnSubscribers`, `OnTargetRemoved`), from hooks and from several
goroutines. It closes the socket (interrupting blocked reads and writes
and a handshake in progress), fails requests in flight with `ErrClosed`,
cancels the context passed to method handlers, discards queued work
(releasing its memory budget and descriptors), drops replies not yet
written (`Stats.DroppedReplies`) and stops reconnecting. It does not wait
for the registration or monitor locks.

The library cannot stop a handler that ignores its context: it keeps
running after Close and its replies fail.

## Conn.Shutdown(ctx)

While draining:

| Item | Behaviour |
|---|---|
| New registrations (`AddObject`, `Listen`, `NewSubscriber`, `Subscribe`, `Monitor`) | `ErrShuttingDown` |
| `Call*`, `Send`, `Lookup`, `Objects`, `Notify*` with the context of a running method or notification handler of this connection (or derived from it) | allowed while the link is up |
| the same with any other context | `ErrShuttingDown` |
| calls made from event listener, monitor, `OnSubscribers` and `OnTargetRemoved` callbacks | external (these callbacks get no context): `ErrShuttingDown` |
| requests in flight when Shutdown started | complete normally |
| link lost, or down | no reconnection; operations that need the link fail with `ErrShuttingDown` |
| requests that still arrive for objects or subscribers | answered with `StatusNotFound` |
| events and notifications without reply, monitor reports | dropped |
| event listeners, monitor, subscriptions | removed at ubusd (best effort) |
| published objects | stay until the transport closes (ubusd drops the replies of removed objects) |
| running and queued handlers, deferred requests | finish and reply |

The transport is closed when handlers, deferred requests, requests in
flight and owed replies are all done.

### Results (per caller)

| Situation of this call | Result |
|---|---|
| the drain completed | nil (also if this caller's context ended afterwards) |
| the connection was already closed before the call | nil |
| this caller's context ended first | error wrapping its `ctx.Err()`; this caller closed the connection by force |
| another caller's context ended and closed the connection while this one waited | `ErrShutdownAborted` |
| `Close` was called while this one waited | `ErrShutdownAborted` |
| own context ended and another's force arrived together | own `ctx.Err()` |
| called with a handler context of this connection | draining starts and completes on its own; returns `ErrShutdownInHandler` without waiting |
| called from a handler with an unrelated context | cannot be detected: it waits for itself until that context ends |

`Close` always returns nil.

## Registrations (Object, Listener, Subscriber, Monitor)

`Close` (and `Object.Remove`) never waits for handlers and may be called
from them. After it returns no new handler invocation of that
registration starts; one already running may finish. Work queued but not
started is discarded and its budget and descriptors returned. For
`Object` the discarded calls are answered with `StatusNotFound`, and
those replies are written before the object is removed; `Remove` honours
its context while doing so. A closed registration is not restored and
leaves `RestoreStatus`. If a restore holds the registration lock until
the context of a removal ends, the registration is forgotten locally and
the context error is returned.

## Owed replies

Replies the library itself owes (refused, unknown method, overload,
discarded by `Object.Remove`) are queued per session (256) and written by
one goroutine; the reader never blocks on a write. A reply that cannot be
queued or written is counted once in `Stats.DroppedReplies`. Replies of
handlers are not counted: their errors are returned to the handler.
`OverloadedCalls` counts refusals for overload whether or not the reply
got out.

## Descriptor ownership

The library closes only descriptors it has not handed over. A file
returned by `CallFD` or `Request.TakeFD` belongs to the caller and is
never closed by the library. Before that it is closed on every failure
path (including `ErrFDLost`, which returns no file).

## Limitations of ubus

- A request that is already on its way when the transport closes gets no
  answer; its caller runs into its timeout. ubusd does not notify callers
  when the object's owner disconnects.
- ubusd drops messages silently when a client's output queue overflows;
  neither side can tell.
- ubusd drops replies for an object that has been removed. A handler still
  running when its object is removed may lose its reply.
- ubusd keeps one monitor per client.

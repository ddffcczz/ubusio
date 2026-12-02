# Connection and registration lifecycle

## Conn.Close

Immediate teardown. It never waits for user handlers, so it is safe to
call from inside any handler (method, event, notification, monitor,
`OnSubscribers`), from hooks and from several goroutines; further calls
return nil. It closes the transport, fails requests in flight with
`ErrClosed`, cancels the context passed to method handlers, discards
queued work (releasing its memory budget and descriptors), stops automatic
reconnection and aborts a connection attempt or restore in progress.

The library cannot stop a handler that ignores its context: a running
handler keeps running after Close and its replies fail.

## Conn.Shutdown(ctx)

Graceful teardown, in this order:

1. New work is refused. Registrations fail with `ErrShuttingDown`. Event
   listeners and the monitor are removed at ubusd and subscriptions ended
   (best effort). Calls and notifications that still arrive for published
   objects or subscribers are answered with `StatusNotFound`; events are
   dropped. Automatic reconnection stops.
2. It waits for running and queued handlers, deferred requests that are
   not completed yet and requests in flight. Outgoing calls stay possible,
   so handlers can finish.
3. It closes the connection like Close.

Published objects stay visible on the bus until step 3: ubusd drops the
replies of a removed object, so removing them first would lose the
replies of the handlers being waited for.

| Situation | Result |
|---|---|
| everything finishes | nil |
| `ctx` ends first | connection closed at once, error wrapping `ctx.Err()` (`errors.Is`) |
| after Close | nil |
| concurrent Shutdown calls | the first does the work, the others return its result; one whose own `ctx` ends first forces Close and returns its `ctx` error |
| Close during Shutdown | Shutdown returns nil |
| called with a handler's context (or derived) | step 1 only, then `ErrShutdownInHandler` without waiting; finish with Close or Shutdown from another goroutine |
| called from a handler with an unrelated context | cannot be detected: it waits for itself until the context ends, so give it a deadline or use Close |

## Registrations (Object, Listener, Subscriber, Monitor)

`Close` (and `Object.Remove`) never waits for handlers and may be called
from them. After it returns no new handler invocation for that
registration starts; one already running may finish. Work queued but not
started is discarded and its memory budget and descriptors returned; for
`Object` the discarded method calls are answered with `StatusNotFound`
before the object is removed (a running handler's reply may be dropped by
ubusd, which ignores replies of removed objects). A closed
registration is not restored after a reconnect and leaves
`RestoreStatus`. To wait for your handlers, synchronise in your own code
(for example a `sync.WaitGroup` around the handler body).

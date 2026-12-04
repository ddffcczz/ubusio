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

## Waiting for a handler is not stopping it

The library can stop **waiting** for user code; it cannot stop its
**execution**: Go has no way to end another goroutine. `Close`, and a
`Shutdown` whose context ends, close the connection without waiting for
handlers. When the context of `Shutdown` ends, what `Shutdown`
guarantees is that the connection is closed when it returns; it does not
guarantee that user code has stopped executing, nor that its side
effects stop. The same holds for `Close`:

- a running handler runs on until it returns, also after `Close` or
  `Shutdown` have returned;
- cancelling the context given to it only asks it to stop, and only code
  that watches the context reacts;
- side effects it has made are not undone and those it still makes are
  not prevented (writes to files, state, other services); only what goes
  through this connection fails;
- the same holds for goroutines a handler started, including those that
  are to complete a deferred request.

What the library does guarantee after a forced close is that it **begins**
no further handler: no method, event, notification or monitor handler and
no `OnSubscribers` or `OnTargetRemoved` callback; queued work is
discarded. (One whose start was
decided just before the close may still be entering your function. The
notifications of the connection itself, `OnReconnect`, `OnDisconnect` and
`Backoff` functions, run in their own goroutines and may still be running
or starting around a close.)
An application that must know its handlers have finished, for example
before releasing what they use, has to track that itself, for instance
with a `sync.WaitGroup`, and wait for it.

## Where the transitions take effect

Each transition has one point in time at which it happens; everything
else is ordered before or after it.

- **Open -> Draining.** One critical section of the connection lock sets
  the state and closes the gate for incoming work. Calls, lookups, sends
  and notifications of this process are admitted and counted under the
  same lock: each is counted before the transition or refused.
  Registrations and subscriptions are counted under it too; one that had
  been accepted but had not reached ubusd at the transition may still
  fail with `ErrShuttingDown`, and the drain waits for it either way.
  Removals (`Close`, `Remove`, `Unsubscribe`) are not refused while
  draining and the drain does not wait for each of them: closing the
  connection removes what is left. An incoming call,
  notification or event is admitted by one step that checks the gate and
  counts the work: it is either counted, and then the drain waits for it,
  or refused. Deferring a request adds to work that is already counted.
- **Draining -> Closed.** Happens once, under the connection lock, by the
  drain, by `Close` or by a `Shutdown` whose context ended; whoever comes
  second changes nothing. The drain does it only if no work is
  outstanding in that same critical section, so a drain cannot overtake
  an admission. All `Shutdown` calls that found the connection not yet
  closed therefore agree: either all return nil, or the connection was
  closed by force and each returns an error (its own context error, or
  `ErrShutdownAborted`). This does not cover a call made with a handler
  context, which does not wait and returns `ErrShutdownInHandler`. A call that finds it already closed returns nil,
  which then says nothing about a drain.
- **Queue against forced close.** A queued item is taken by a worker or
  discarded by the close, never both. A worker that took one checks for
  the close as the last step before calling your function; a close that
  takes effect after that check does not stop this one start. Its budget
  and descriptor are released once either way.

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

A handler that is running keeps running after `Close` (see above); its
replies fail.

## Conn.Shutdown(ctx)

While draining:

| Item | Behaviour |
|---|---|
| New registrations (`AddObject`, `Listen`, `NewSubscriber`, `Subscribe`, `Monitor`) | `ErrShuttingDown` |
| `Call*`, `Send`, `Lookup`, `Objects`, `Notify*` with the context of a running method or notification handler of this connection (or derived from it) | allowed while the link is up |
| the same with any other context, including a handler context kept after its handler returned (for a deferred request: after `Complete`) | `ErrShuttingDown` |
| calls made from event listener, monitor, `OnSubscribers` and `OnTargetRemoved` callbacks | external (these callbacks get no context): `ErrShuttingDown` |
| requests in flight when Shutdown started | complete normally |
| `Subscribe`, `Watch`, `SubscribeID` under way when Shutdown started | the drain waits for them; they end as they otherwise would (also with an ordinary request error, e.g. a lost link) or fail with `ErrShuttingDown` |
| link lost, or down | no reconnection; operations that need the link fail with `ErrShuttingDown` |
| requests that still arrive for objects or subscribers | answered with `StatusNotFound` |
| events and notifications without reply, monitor reports | dropped |
| event listeners, monitor, subscriptions | removed at ubusd (best effort) |
| published objects | stay until the transport closes (ubusd drops the replies of removed objects) |
| running and queued handlers, deferred requests | finish and reply |

A method call or notification is admitted when it is queued for its
handler; the transition to Draining and the admission check exclude each
other. Admitted work, queued or deferred, is run and answered as far as
the link allows; what arrives later is not admitted. It is not answered
if its object is removed meanwhile, the link is lost or `Shutdown` is
turned into a forced close.

When handlers, deferred requests and requests in flight are done, the
replies owed at that moment are written, the library waits (at most five
seconds) until ubusd confirms with a round trip that it has processed
them, and the transport is closed. Without this ubusd could drop a client
that has closed without reading its last replies. The round trip is best
effort: if ubusd does not answer within the five seconds (it has stopped
reading, or dropped the answer because the output queue of this client is
full), the connection is closed all the same, `Shutdown` still returns
nil, and the last replies may be lost. A `Shutdown` whose context ends
during that wait returns its context error as at any other time.
Requests that keep arriving after that point are still refused, best
effort: a peer that never stops calling cannot delay the shutdown.

### Results (per caller)

| Situation of this call | Result |
|---|---|
| the drain completed | nil (also if this caller's context ended afterwards); it does not prove that ubusd confirmed the last replies |
| the connection was already closed before the call | nil |
| this caller's context ended first | error wrapping its `ctx.Err()`; this caller closed the connection by force |
| another caller's context ended and closed the connection while this one waited | `ErrShutdownAborted` |
| `Close` was called while this one waited | `ErrShutdownAborted` |
| own context ended and another's force arrived together | own `ctx.Err()` |
| called with a handler context of this connection | draining starts and completes on its own; returns `ErrShutdownInHandler` without waiting |
| called from a handler with an unrelated context | cannot be detected: it waits for itself until that context ends |

`Close` always returns nil.

## Registrations (Object, Listener, Subscriber, Monitor)

Changes of a registration at ubusd (adding, restoring, repairing,
removing, subscribing) belong to the library. They never overlap for one
registration, and once started they are carried through under the
connection's context: the caller's context bounds only how long the caller
waits. Without a deadline of its own the caller waits no longer than the
request timeout for the whole call: for a connection, for a restore under
way, for other changes and for ubusd.

- A creation (`AddObject`, `Listen`, `NewSubscriber`, `Monitor`) whose
  caller gave up is undone when ubusd answers. Until then the path or the
  monitor slot may still be taken: a new `AddObject` of the same path can
  fail briefly, a new `Monitor` waits. This also holds for an answer that
  arrives after the request timeout. Until the change ends, `Shutdown`
  waits for it, as long as its own context allows. The registration itself
  is given up at the latest a request timeout after its caller; undoing
  it, and withdrawing it while `Shutdown` is under way, are further
  requests with that timeout each, so the whole can take up to about three
  request timeouts (without a request timeout: until ubusd answers).
- A creation in flight when `Shutdown` starts completes; its listener or
  monitor is then removed at ubusd like the others.
- Subscribing (`Subscribe`, `Watch`, `SubscribeID`) follows the same rule.
  A `Subscriber` subscribes to an object once, also when asked to both by
  path and by id, and keeps the subscription until both are removed.
  The changes of one `Subscriber` take turns; a call for a target that
  another call is subscribing waits for it, as long as its own context
  allows, and tries itself if that one failed or was given up. A
  subscription whose caller gave up, or whose request ubusd did not answer,
  is removed at ubusd before the next change of the subscriber starts, so
  the removal cannot take a later subscription away. Until ubusd has
  answered, notifications may still reach the handler. The removal is best
  effort: if ubusd does not answer it within two seconds, the subscription
  may stay until the `Subscriber` is closed.
- `Unsubscribe` and `UnsubscribeID` forget the subscription at once and
  remove it at ubusd whatever happens to the caller's context, without
  taking a turn among the changes. A subscription to the same object waits
  for that removal, and with it the later changes of the `Subscriber`. A
  removal request that cannot be sent in time (the request timeout, or a
  later deadline of the call) leaves the subscription at ubusd until the
  `Subscriber` is closed. A target that goes away before the subscription
  to it is recorded leaves a watched path pending; a `Subscribe` that was
  making it fails with `StatusNotFound`.
- A removal whose caller gave up goes on; a further `Close` or `Remove`
  waits for it and returns its result. A failed removal is tried again by
  the next one. Losing the connection removes the registration too.
- A registration closed while it is being restored or repaired is removed
  from the new session; a closed one is not re-created.
- `Monitor` after `Close` of the previous one waits until that is gone, so
  a late removal cannot take the new monitor away.

`Close` (and `Object.Remove`) never waits for handlers and may be called
from them. After it returns no new handler invocation of that
registration starts; one already running may finish. Work queued but not
started is discarded and its budget and descriptors returned. For
`Object` the discarded calls are answered with `StatusNotFound`, and
those replies are written before the object is removed. A closed
registration leaves `RestoreStatus`.

## Work of a lost session

Method calls and notifications that were queued but not started when their
session ended are discarded at once (with their queue slots, budget and
descriptors) and never run on a reconnected link: nobody could receive
their reply. Lost replies count in `Stats.DroppedReplies`, notifications
that expect none in `Stats.DroppedNotifications`. Method calls sent
without waiting for a reply are discarded without being counted. Handlers
already running go on; their replies fail. Events and monitor reports
already received are still delivered.

## Backoff functions

`Backoff` functions given to `WithReconnect` and `WithRestoreRetry` run in
their own goroutine, so they may call `Close` or `Shutdown`. Closing the
connection does not wait for one that is still running.

## Owed replies

Replies the library itself owes (refused, unknown method, invalid
arguments, overload, discarded by `Object.Remove`) are queued per session (256) and written by
one goroutine; the reader never blocks on a write. A reply that cannot be
queued or written is counted once in `Stats.DroppedReplies`, as is a
failure to send the status when a handler returns. Errors of `Reply` and
`Complete` calls are returned to their caller.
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

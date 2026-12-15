package ubusio

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"
)

// A connection has two independent states under Conn.mu.
//
// Its life goes Open -> Draining -> Closed. Only the first Shutdown
// enters Draining; only closeLocked enters Closed.
//
// Its link goes Down -> Connecting -> Up. Connecting is entered only by
// the holder of the reconnector's token and only while Open, a session
// is installed only while Open, and Up -> Down is done only by the
// session's reader (lost).
//
// Lock order: regSem -> operation lock of a registration (see ops.go) ->
// recon.mu -> Conn.mu -> reg.mu -> (Object.pmu | orderedQueue.mu) ->
// workerPool.mu -> tracker.mu. session.mu may be taken under Conn.mu and
// nothing is locked under it; under request.mu only the descriptor
// tracker, a leaf, is locked. No network I/O happens under Conn.mu; I/O
// under regSem and operation locks is bounded by a context, and Close and
// Shutdown never wait for them longer than their own context.
type lifeState uint8

const (
	lifeOpen lifeState = iota
	lifeDraining
	lifeClosed
)

type linkState uint8

const (
	linkDown linkState = iota
	linkConnecting
	linkUp
)

// Errors of the connection lifecycle.
var (
	// ErrShuttingDown is returned while Shutdown is in progress, for new
	// registrations, for calls that are not made with the context of a
	// running handler of the connection, and for requests that would need
	// a new connection.
	ErrShuttingDown = errors.New("ubusio: connection is shutting down")
	// ErrShutdownInHandler is returned by Shutdown when it is called with
	// the context of a handler of the same connection: waiting would wait
	// for the caller itself. Shutdown has been started and completes on
	// its own; use Close to force it.
	ErrShutdownInHandler = errors.New("ubusio: Shutdown called from a handler")
	// ErrShutdownAborted is returned by a Shutdown that was waiting when
	// the connection was closed by force: by Close, or by another
	// Shutdown whose context ended.
	ErrShutdownAborted = errors.New("ubusio: shutdown aborted: connection closed by force")
)

// handlerKey marks the context passed to method and notification
// handlers; its value is the *Request being handled.
type handlerKey struct{}

// invocationOf returns the running handler invocation of c that ctx
// belongs to, nil if there is none: a context kept after its handler
// returned (or, for a deferred request, completed) no longer counts.
func (c *Conn) invocationOf(ctx context.Context) *Request {
	r, _ := ctx.Value(handlerKey{}).(*Request)
	if r == nil || r.sess.c != c || !r.running.Load() && !r.open.Load() {
		return nil
	}
	return r
}

// testHooks let tests stop the library at precise points.
type testHooks struct {
	// dial replaces the connection to ubusd; tests use it to run a session
	// over an in-memory connection.
	dial func(ctx context.Context) (net.Conn, error)
	// dialed runs in Dial after the connection attempt, before the
	// reconnector's token is returned.
	dialed func(c *Conn)
	// beforeInstall runs after a restore, before the new session is
	// installed.
	beforeInstall func()
	// accepted runs on the reader goroutine when a method call passed the
	// admission gate and was queued.
	accepted func()
	// afterTake runs after a worker picked a queued call or notification,
	// before its handler is started.
	afterTake func()
	// afterLookup runs in a call by path between the lookup and the
	// invocation.
	afterLookup func()
	// registering runs in a subscription change, and in an attempt to
	// restore a path subscription, after it passed the state checks,
	// before its request is sent.
	registering func()
	// subscriberMade runs in Conn.Subscribe between creating the
	// subscriber and subscribing it.
	subscriberMade func()
	// beforeReply runs in a session's reply writer before it writes a
	// queued reply.
	beforeReply func()
	// closing runs when the connection has entered Closed, before the
	// transport is torn down.
	closing func()
	// entered runs in Shutdown, under Conn.mu, with the life state the
	// call found.
	entered func(ctx context.Context, found lifeState)
	// beforeResult runs in Shutdown after it stopped waiting, before it
	// decides its result.
	beforeResult func(ctx context.Context)
}

// stateError is the error of an operation refused by the life state;
// c.mu held.
func (c *Conn) stateError() error {
	switch c.life {
	case lifeClosed:
		return ErrClosed
	case lifeDraining:
		return ErrShuttingDown
	}
	return nil
}

// halted reports that the connection has been closed: no callback may
// begin any more. Every start of one checks it last. A drain closes only
// once no work is left, so only a forced close makes this refuse anything.
func (c *Conn) halted() bool { return c.closedCtx.Err() != nil }

func (c *Conn) draining() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.life == lifeDraining
}

// registrable reports whether new registrations are accepted.
func (c *Conn) registrable() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stateError()
}

// countWork counts a new registration as outstanding work, unless the
// connection no longer accepts them.
func (c *Conn) countWork() (done func(), err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.stateError(); err != nil {
		return nil, err
	}
	c.worker.work.add()
	return c.worker.work.done, nil
}

// holdDrain makes a drain wait until the returned function is called, if
// the connection still accepts new work. If it does not, there is nothing
// to hold: the checks on the way of the operation refuse it.
func (c *Conn) holdDrain() (release func()) {
	done, err := c.countWork()
	if err != nil {
		return func() {}
	}
	return done
}

// admit admits a public operation that sends requests. While draining,
// only calls made with the context of a handler of this connection are
// admitted. The operation counts as outstanding work until done is
// called.
func (c *Conn) admit(ctx context.Context) (done func(), err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.stateError(); err != nil {
		if c.life != lifeDraining || c.invocationOf(ctx) == nil {
			return nil, err
		}
	}
	c.worker.work.add()
	return c.worker.work.done, nil
}

// closeLocked enters Closed; c.mu held. It reports whether this call did
// it: that caller must run teardown after releasing c.mu. graceful
// records that a drain completed.
func (c *Conn) closeLocked(graceful bool) bool {
	if c.life == lifeClosed {
		return false
	}
	c.life = lifeClosed
	c.graceful = graceful
	c.reconnectCancel()
	c.closedCancel() // cancels the handler context too
	close(c.closeCh)
	return true
}

// teardown closes the transport and releases everything. It waits only
// for library goroutines, all of which end once the contexts are
// cancelled and the socket is closed, never for user handlers.
func (c *Conn) teardown() {
	if h := c.opts.hooks.closing; h != nil {
		h()
	}
	c.mu.Lock()
	s := c.sess
	c.mu.Unlock()
	if s != nil {
		s.close(ErrClosed)
		<-s.readerDone
	}
	c.recon.wait()
	c.bg.Wait()
	c.writers.Wait()
	c.fds.closeAll()
	c.worker.stop()
	close(c.torn)
}

// Close closes the connection at once. Pending requests fail with
// ErrClosed, the context passed to handlers is cancelled, queued handler
// work is discarded (its memory budget and descriptors released), replies
// not yet written are dropped, automatic reconnection stops and a
// connection attempt in progress is aborted. Blocked socket reads and
// writes are interrupted. It is idempotent and safe for concurrent use.
// See Shutdown for the graceful variant.
//
// Close never waits for user handlers, so it may be called from inside
// any handler. It stops waiting for them, it does not stop them: a
// running handler, and any goroutine it started, goes on after Close
// returned, cancelling its context only asks it to end, and what it does
// outside this connection is neither prevented nor undone. Its replies
// and calls on this connection fail. No further handler is begun, except
// one whose start was decided just before. To know that handlers have
// finished, track them in the application.
func (c *Conn) Close() error {
	c.mu.Lock()
	first := c.closeLocked(false)
	c.mu.Unlock()
	if first {
		c.teardown()
	}
	<-c.torn
	return nil
}

// Shutdown closes the connection gracefully. When it starts:
//
//   - new registrations fail with ErrShuttingDown;
//   - new calls, sends and notifications fail with ErrShuttingDown unless
//     they are made with the context of a running handler of this
//     connection (or one derived from it), until it returns or, for a
//     deferred request, completes. Event listener, subscriber
//     OnTargetRemoved, OnSubscribers and monitor callbacks receive no
//     context, so their calls count as external;
//   - no new handler invocation is accepted: requests that still arrive
//     are answered with StatusNotFound, events and notifications are
//     dropped;
//   - reconnection stops: if the connection is or gets lost, operations
//     that need it fail with ErrShuttingDown;
//   - event listeners and the monitor are removed at ubusd and
//     subscriptions ended (best effort). Published objects stay until the
//     connection closes, because ubusd drops the replies of a removed
//     object.
//
// The connection keeps working otherwise: running and queued handlers
// finish and send their replies, requests in flight and the calls handlers
// make receive theirs. Every method call or notification admitted before
// Shutdown started is run and answered as far as the link allows. When
// all handlers, deferred requests and requests in flight are done, the
// replies the library owes at that point are written, ubusd is given up
// to five seconds to confirm that it has processed them, and the
// transport is closed. That confirmation is best effort: if it does not
// come, the connection is closed all the same, and replies ubusd had not
// read may be lost. Refusals of requests that keep arriving after that
// point are best effort and do not delay it.
//
// The result belongs to the caller:
//
//   - nil: all admitted work finished and the connection was closed by
//     the drain, whether or not ubusd confirmed the last replies; or it
//     was closed before this call, in whatever way;
//   - an error wrapping ctx.Err(): the context of this call ended first;
//     this call closed the connection by force, as Close does;
//   - ErrShutdownAborted: while this call was waiting, the connection was
//     closed by force, by Close or by another Shutdown whose context
//     ended.
//
// Called with the context of a handler of this connection, Shutdown
// starts draining and returns ErrShutdownInHandler without waiting. Other
// contexts cannot be told apart: a handler that calls Shutdown with an
// unrelated context waits for itself until that context ends.
//
// When the context of a call ends first, Shutdown guarantees that the
// connection is closed when it returns. It does not guarantee that user
// code has stopped executing, nor that its side effects stop: as after
// Close, running handlers, and goroutines they started, go on, cancelling
// their context only asks them to end, and what they do outside this
// connection is neither prevented nor undone.
func (c *Conn) Shutdown(ctx context.Context) error {
	c.mu.Lock()
	if h := c.opts.hooks.entered; h != nil {
		h(ctx, c.life)
	}
	switch c.life {
	case lifeClosed:
		c.mu.Unlock()
		<-c.torn
		return nil
	case lifeOpen:
		c.life = lifeDraining
		c.reconnectCancel()
		c.worker.work.closeGate()
		go c.drain()
	}
	c.mu.Unlock()
	if c.invocationOf(ctx) != nil {
		return ErrShutdownInHandler
	}

	select {
	case <-c.closeCh:
	case <-ctx.Done():
	}
	if h := c.opts.hooks.beforeResult; h != nil {
		h(ctx)
	}
	var err error
	forced := false
	c.mu.Lock()
	switch {
	case c.life == lifeClosed && c.graceful:
		// The drain completed, whatever happened to ctx since.
	case ctx.Err() != nil:
		forced = c.closeLocked(false)
		err = fmt.Errorf("ubusio: shutdown: %w (connection closed)", ctx.Err())
	default:
		err = ErrShutdownAborted
	}
	c.mu.Unlock()
	if forced {
		c.teardown()
	}
	<-c.torn
	return err
}

// drain is the goroutine that performs a graceful shutdown. Its context
// ends only when the connection is closed.
func (c *Conn) drain() {
	c.unregisterAll(c.closedCtx)
	for {
		if !c.worker.work.wait(c.closeCh) {
			return // closed by force
		}
		// The work is done: let out the replies queued so far and wait
		// until ubusd has taken them. Requests arriving from now on are
		// refused, but a stream of them must not keep the connection open.
		if s, _ := c.liveSession(); s != nil {
			if s.flush(c.closedCtx) != nil {
				return
			}
			c.confirm(s)
		}
		c.mu.Lock()
		if !c.worker.work.idle() {
			c.mu.Unlock()
			continue
		}
		first := c.closeLocked(true)
		c.mu.Unlock()
		if first {
			c.teardown()
		}
		return
	}
}

// confirmTimeout bounds the wait of a drain for ubusd to take what was
// written.
const confirmTimeout = 5 * time.Second

// confirm waits, best effort, until ubusd has processed everything written
// on s so far, by a round trip: it handles the messages of a client in
// order. Closing right after writing is not enough: when ubusd fails to
// write to a client that has gone, it drops that client without reading
// what it had still sent.
func (c *Conn) confirm(s *session) {
	ctx, cancel := context.WithTimeout(c.closedCtx, confirmTimeout)
	defer cancel()
	_ = c.do(ctx, exchange{
		typ:    msgPing,
		match:  peerIs(0),
		sess:   s,
		build:  func(*msgBuilder) error { return nil },
		handle: func(_ *session, m *message) (bool, error) { return m.typ == msgStatus, nil },
	})
}

// unregisterAll stops ubusd from routing new events, notifications and
// monitor reports to the connection, best effort and without closing the
// registrations: queued work still runs.
func (c *Conn) unregisterAll(ctx context.Context) {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	if c.regSem.RLock(ctx) != nil {
		return
	}
	defer c.regSem.RUnlock()
	s, _ := c.liveSession()
	if s == nil {
		return
	}
	c.reg.mu.Lock()
	listeners := make([]*Listener, 0, len(c.reg.listeners))
	for l := range c.reg.listeners {
		listeners = append(listeners, l)
	}
	subscribers := make([]*Subscriber, 0, len(c.reg.subscribers))
	for sub := range c.reg.subscribers {
		subscribers = append(subscribers, sub)
	}
	mon := c.reg.monitor
	c.reg.mu.Unlock()

	for _, l := range listeners {
		if l.op.Lock(ctx) == nil {
			_ = c.removeBound(ctx, s, &l.bind)
			l.op.Unlock()
		}
	}
	for _, sub := range subscribers {
		if sub.changes.Lock(ctx) != nil {
			continue
		}
		for _, id := range sub.targets() {
			_ = sub.watchMsg(ctx, s, msgUnsubscribe, id)
		}
		sub.changes.Unlock()
	}
	if mon != nil && c.monOp.Lock(ctx) == nil {
		_ = mon.removeLocked(ctx)
		c.monOp.Unlock()
	}
}

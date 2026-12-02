package ubusio

import (
	"context"
	"errors"
	"fmt"
)

// Errors of the connection lifecycle.
var (
	// ErrShuttingDown is returned by registrations (AddObject, Listen,
	// Subscribe, Monitor ...) made while Shutdown is in progress.
	ErrShuttingDown = errors.New("ubusio: connection is shutting down")
	// ErrShutdownInHandler is returned by Shutdown when it is called with
	// the context of a handler: waiting for running handlers would wait
	// for the caller itself. The non-waiting part has been done (see
	// Shutdown); finish with Close or call Shutdown from another
	// goroutine.
	ErrShutdownInHandler = errors.New("ubusio: Shutdown called from a handler")
)

// handlerKey marks the context passed to method handlers.
type handlerKey struct{}

// Shutdown closes the connection gracefully:
//
//  1. It stops accepting new work: registrations fail with
//     ErrShuttingDown, event listeners and the monitor are removed at
//     ubusd and subscriptions ended (best effort), requests that still
//     arrive for published objects or subscribers are answered with
//     StatusNotFound instead of running, events and notifications that
//     still arrive are dropped, and automatic reconnection stops. Work
//     that was already queued or running is kept. The published objects
//     themselves stay until the connection closes, because ubusd drops
//     the replies of a removed object.
//  2. It waits until every running and queued handler, every deferred
//     request that is not completed yet and every request in flight has
//     finished.
//  3. It closes the connection like Close.
//
// If ctx ends before that, the connection is closed at once (as by Close:
// handler contexts are cancelled, queued work is discarded) and an error
// wrapping ctx.Err() is returned. A handler that ignores its context
// keeps running after that; the library cannot stop it.
//
// Outgoing calls stay possible while Shutdown waits, so that handlers can
// finish their work. Shutdown is safe to call concurrently with itself
// and with Close: the first call does the work, the others wait for its
// result (or for their own ctx). After Close, Shutdown returns nil.
//
// Shutdown must not be called from a handler with the handler's context
// (or one derived from it): that is detected, the non-waiting part (1) is
// done and ErrShutdownInHandler is returned without waiting. Other
// contexts cannot be told apart: a handler that calls Shutdown with an
// unrelated context waits for itself until that context ends, so give it
// a deadline or call Close.
func (c *Conn) Shutdown(ctx context.Context) error {
	if c.isClosed() {
		return nil
	}
	c.sdOnce.Do(func() {
		c.draining.Store(true)
		c.stopRecon.Store(true)
		c.unregisterAll(ctx)
	})
	if ctx.Value(handlerKey{}) != nil {
		return ErrShutdownInHandler
	}

	c.sdMu.Lock()
	lead := c.sdDone == nil
	if lead {
		c.sdDone = make(chan struct{})
	}
	done := c.sdDone
	c.sdMu.Unlock()

	if !lead {
		select {
		case <-done:
			return c.sdErr
		case <-ctx.Done():
			c.Close()
			return shutdownError(ctx.Err())
		case <-c.closeCh:
			return nil
		}
	}
	err := c.worker.work.wait(ctx, c.closeCh)
	if err != nil {
		err = shutdownError(err)
	}
	c.Close()
	c.sdErr = err
	close(done)
	return err
}

func shutdownError(err error) error {
	return fmt.Errorf("ubusio: shutdown: %w (connection closed)", err)
}

// unregisterAll stops ubusd from routing new events and notifications to
// the connection, best effort and without touching the registrations'
// own state: queued work still runs. It removes the event listeners and
// the monitor and ends the subscriptions of the subscribers. Published
// objects and subscriber objects stay until the connection closes: ubusd
// drops the replies of removed objects, so running handlers could not
// answer. Requests that still arrive for them are refused (see incoming).
func (c *Conn) unregisterAll(ctx context.Context) {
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

	c.regLock.RLock()
	defer c.regLock.RUnlock()
	s, _ := c.liveSession()
	if s == nil {
		return
	}
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	for _, l := range listeners {
		c.removeBound(ctx, s, &l.bind)
	}
	for _, sub := range subscribers {
		sub.mu.Lock()
		targets := make([]uint32, 0, len(sub.byID))
		for id := range sub.byID {
			targets = append(targets, id)
		}
		sub.mu.Unlock()
		for _, id := range targets {
			sub.watchMsg(ctx, s, msgUnsubscribe, id)
		}
	}
	if mon != nil {
		if _, ok := mon.bind.idOn(s); ok {
			mon.bind.clear()
			c.invokeInternal(ctx, s, systemObjectMonitor, "remove", nil)
		}
	}
}

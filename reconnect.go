package ubusio

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"time"
)

// Backoff returns the delay before reconnect attempt n (starting at 1).
type Backoff func(attempt int) time.Duration

// ExponentialBackoff returns a Backoff doubling from min up to max, with
// up to 20% random jitter.
func ExponentialBackoff(min, max time.Duration) Backoff {
	if min <= 0 {
		min = 100 * time.Millisecond
	}
	if max < min {
		max = min
	}
	return func(attempt int) time.Duration {
		d := min
		for i := 1; i < attempt && d < max; i++ {
			d *= 2
		}
		if d > max {
			d = max
		}
		return d - time.Duration(rand.Int63n(int64(d)/5+1))
	}
}

// WithReconnect makes the connection re-establish itself in the
// background after it is lost, waiting backoff(n) before attempt n.
// After reconnecting, published objects are registered again (with new
// ids), event listeners and path subscriptions are restored and the
// lookup cache is cleared. Requests that were in flight when the
// connection broke fail with ErrConnectionLost and are not retried;
// requests made while disconnected wait for the new connection, bounded
// by their context.
func WithReconnect(backoff Backoff) Option {
	return func(o *options) {
		if backoff == nil {
			backoff = ExponentialBackoff(100*time.Millisecond, 5*time.Second)
		}
		o.reconnect = backoff
	}
}

// WithLazyConnect makes Dial return without connecting: the connection
// is established by the first request and, after a loss, re-established
// by the next request (restoring registrations like WithReconnect).
func WithLazyConnect() Option {
	return func(o *options) { o.lazy = true }
}

// OnReconnect sets a hook called after the connection was
// re-established. err joins the errors of registrations that could not
// be restored (they are retried on the next reconnect).
func OnReconnect(fn func(c *Conn, err error)) Option {
	return func(o *options) { o.onReconnect = fn }
}

// OnDisconnect sets a hook called when an established connection is
// lost.
func OnDisconnect(fn func(c *Conn, err error)) Option {
	return func(o *options) { o.onDisconnect = fn }
}

// reconnector serialises connection attempts: whoever holds the token
// (running) is the only one that may connect. In reconnect mode only the
// background loop dials; in lazy mode without it the waiting caller does.
type reconnector struct {
	mu      sync.Mutex
	running bool
	changed chan struct{} // closed on every change of the connection
	wg      sync.WaitGroup
}

// wait returns once no connection attempt, reconnect loop or repair is
// running. It must be called after the connection entered Closed: the
// barrier on r.mu guarantees that nothing new registers with wg.
func (r *reconnector) wait() {
	r.mu.Lock()
	r.mu.Unlock()
	r.wg.Wait()
}

// changedCh returns the channel closed at the next change; r.mu held.
func (r *reconnector) changedCh() chan struct{} {
	if r.changed == nil {
		r.changed = make(chan struct{})
	}
	return r.changed
}

// broadcast wakes everybody waiting for a change; r.mu held.
func (r *reconnector) broadcast() {
	if r.changed != nil {
		close(r.changed)
		r.changed = nil
	}
}

// take acquires the token if it is free and the connection is Open.
func (r *reconnector) take(c *Conn) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := c.registrable(); err != nil {
		return err
	}
	r.running = true
	r.wg.Add(1)
	return nil
}

// release returns the token.
func (r *reconnector) release() {
	r.mu.Lock()
	r.running = false
	r.broadcast()
	r.mu.Unlock()
	r.wg.Done()
}

// releaseDialed returns the token Dial held. A session lost before that
// found the token taken, so the reconnect loop is started here.
func (r *reconnector) releaseDialed(c *Conn) {
	r.mu.Lock()
	c.mu.Lock()
	lost := c.everConnected && c.link != linkUp
	c.mu.Unlock()
	r.running = false
	if lost && c.opts.reconnect != nil {
		r.startLocked(c, false)
	}
	r.broadcast()
	r.mu.Unlock()
	r.wg.Done()
}

// connectNow returns a live session, waiting for the background loop in
// reconnect mode (starting it if needed) or connecting itself in lazy
// mode.
func (r *reconnector) connectNow(ctx context.Context, c *Conn) (*session, error) {
	for {
		r.mu.Lock()
		c.mu.Lock()
		life, link, s, first := c.life, c.link, c.sess, !c.everConnected
		c.mu.Unlock()
		var err error
		switch {
		case life == lifeClosed:
			err = ErrClosed
		case link == linkUp && !s.isDead():
			r.mu.Unlock()
			return s, nil
		case life == lifeDraining:
			err = ErrShuttingDown
		}
		if err != nil {
			r.mu.Unlock()
			return nil, err
		}
		// With the link still Up the reader of the dead session has yet
		// to report it: wait for that.
		if link != linkUp && !r.running {
			if c.opts.reconnect != nil {
				r.startLocked(c, first)
			} else {
				r.running = true
				r.wg.Add(1)
				r.mu.Unlock()
				err := c.dialFor(ctx)
				r.release()
				if err != nil {
					if serr := c.registrable(); serr != nil {
						return nil, serr
					}
					return nil, err
				}
				continue
			}
		}
		ch := r.changedCh()
		r.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.reconnectCtx.Done():
			// Draining or closed: the loop above reports which.
		}
	}
}

// dialFor is an attempt made for a caller: bounded by its context and
// aborted when reconnecting ends.
func (c *Conn) dialFor(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(c.reconnectCtx, cancel)()
	return c.attempt(ctx)
}

// startLocked starts the background loop; r.mu held, token free. With
// immediate the first attempt is made without delay (first use of a lazy
// connection).
func (r *reconnector) startLocked(c *Conn, immediate bool) {
	if c.registrable() != nil {
		return
	}
	r.running = true
	r.wg.Add(1)
	go r.loop(c, immediate)
}

func (r *reconnector) loop(c *Conn, immediate bool) {
	defer r.wg.Done()
	for attempt := 1; ; attempt++ {
		if r.done(c) {
			return
		}
		if !immediate && !c.pause(c.opts.reconnect, attempt, nil) {
			r.mu.Lock()
			r.running = false
			r.broadcast()
			r.mu.Unlock()
			return
		}
		immediate = false
		ctx, cancel := context.WithTimeout(c.reconnectCtx, c.attemptTimeout())
		err := c.attempt(ctx)
		cancel()
		r.mu.Lock()
		r.broadcast()
		r.mu.Unlock()
		if err == nil {
			attempt = 0
		}
	}
}

// pause waits backoff(attempt). It reports false if reconnecting ended or
// stop was closed first. backoff is user code that may take its time or
// call Close, which waits for the caller: it runs in a goroutine nobody
// waits for.
func (c *Conn) pause(backoff Backoff, attempt int, stop <-chan struct{}) bool {
	delay := make(chan time.Duration, 1)
	go func() { delay <- backoff(attempt) }()
	var t <-chan time.Time
	for {
		select {
		case d := <-delay:
			timer := time.NewTimer(d)
			defer timer.Stop()
			t = timer.C
		case <-t:
			return true
		case <-c.reconnectCtx.Done():
			return false
		case <-stop:
			return false
		}
	}
}

// done ends the loop, giving up the token, when the link is up or the
// connection is not Open. The check runs under r.mu, so a session lost
// right after it finds the token free and starts a new loop.
func (r *reconnector) done(c *Conn) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	c.mu.Lock()
	over := c.life != lifeOpen || c.link == linkUp
	c.mu.Unlock()
	if !over {
		return false
	}
	r.running = false
	r.broadcast()
	return true
}

func (c *Conn) attemptTimeout() time.Duration {
	if c.opts.requestTimeout > 0 {
		return c.opts.requestTimeout
	}
	return DefaultRequestTimeout
}

// liveSession returns the current session if the link is up, or
// ErrClosed.
func (c *Conn) liveSession() (*session, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.life == lifeClosed {
		return nil, ErrClosed
	}
	if c.link == linkUp && !c.sess.isDead() {
		return c.sess, nil
	}
	return nil, nil
}

// attempt dials, restores the registrations on the new session and
// installs it. The caller holds the reconnector's token; ctx ends when
// reconnecting does. Registration changes are blocked while restoring.
func (c *Conn) attempt(ctx context.Context) (err error) {
	c.mu.Lock()
	if err := c.stateError(); err != nil {
		c.mu.Unlock()
		return err
	}
	c.link = linkConnecting
	c.mu.Unlock()
	var s *session
	defer func() {
		if err == nil {
			return
		}
		c.mu.Lock()
		if c.link == linkConnecting {
			c.link = linkDown
		}
		c.mu.Unlock()
		if s != nil {
			s.close(err)
		}
	}()

	if s, err = c.dial(ctx); err != nil {
		return err
	}
	if err = c.regSem.Lock(ctx); err != nil {
		return err
	}
	defer c.regSem.Unlock()
	failed := c.restore(ctx, s)
	if h := c.opts.hooks.beforeInstall; h != nil {
		h()
	}
	c.mu.Lock()
	if err = c.stateError(); err == nil && s.isDead() {
		err = ErrConnectionLost
	}
	if err != nil {
		c.mu.Unlock()
		return err
	}
	reconnected := c.everConnected
	c.everConnected = true
	// Published together with the session: nobody sees the new link with
	// the cache or restore status of the old one.
	c.cacheReset()
	c.setRestoreStatus(failed)
	c.sess = s
	c.link = linkUp
	c.mu.Unlock()
	if len(failed) > 0 {
		c.recon.startRepair(c, s, failed)
	}
	if reconnected && c.opts.onReconnect != nil {
		go c.opts.onReconnect(c, joinFailures(failed))
	}
	return nil
}

// lost is called by the reader of a session that ended: the only way
// from link Up to Down.
func (c *Conn) lost(s *session, err error) {
	r := &c.recon
	r.mu.Lock()
	c.mu.Lock()
	if c.sess != s || c.link != linkUp {
		c.mu.Unlock()
		r.mu.Unlock()
		return
	}
	c.link = linkDown
	life := c.life
	c.mu.Unlock()
	r.broadcast()
	if life == lifeOpen && c.opts.reconnect != nil && !r.running {
		r.startLocked(c, false)
	}
	r.mu.Unlock()
	if life != lifeClosed && c.opts.onDisconnect != nil {
		go c.opts.onDisconnect(c, err)
	}
}

// registration runs fn on the current live session with the
// registration lock held shared, so that it cannot interleave with a
// restore.
func (c *Conn) registration(ctx context.Context, fn func(s *session) error) error {
	if err := c.registrable(); err != nil {
		return err
	}
	s, err := c.session(ctx)
	if err != nil {
		return err
	}
	if err := c.regSem.RLock(ctx); err != nil {
		return err
	}
	defer c.regSem.RUnlock()
	if err := c.registrable(); err != nil {
		return err
	}
	if cur, _ := c.liveSession(); cur != s {
		return ErrConnectionLost
	}
	if h := c.opts.hooks.registering; h != nil {
		h()
	}
	return fn(s)
}

// onCurrent runs fn on the current session, if there is one, with the
// registration lock held shared. Without a live connection there is
// nothing to undo on the daemon side.
func (c *Conn) onCurrent(ctx context.Context, fn func(s *session) error) error {
	if err := c.regSem.RLock(ctx); err != nil {
		return err
	}
	defer c.regSem.RUnlock()
	s, err := c.liveSession()
	if s == nil {
		if errors.Is(err, ErrClosed) {
			return nil
		}
		return err
	}
	err = fn(s)
	if errors.Is(err, ErrConnectionLost) || errors.Is(err, ErrClosed) {
		return nil
	}
	return err
}

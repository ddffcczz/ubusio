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

// reconnector serialises connection attempts and runs the background
// reconnect loop.
type reconnector struct {
	mu      sync.Mutex
	running bool
	changed chan struct{}
	wg      sync.WaitGroup
}

// wait returns once no connection attempt or reconnect loop is running.
// It must be called after closeCh was closed: the barrier on r.mu
// guarantees that no new attempt registers with wg afterwards.
func (r *reconnector) wait() {
	r.mu.Lock()
	r.mu.Unlock()
	r.wg.Wait()
}

// broadcast wakes everybody waiting for a connection state change;
// r.mu must be held.
func (r *reconnector) broadcast() {
	if r.changed != nil {
		close(r.changed)
	}
	r.changed = make(chan struct{})
}

// connectNow returns a live session, connecting on demand in lazy mode
// or waiting for the background loop in reconnect mode.
func (r *reconnector) connectNow(ctx context.Context, c *Conn) (*session, error) {
	for {
		if s, err := c.liveSession(); s != nil || err != nil {
			return s, err
		}
		r.mu.Lock()
		if r.changed == nil {
			r.changed = make(chan struct{})
		}
		if r.running {
			ch := r.changed
			r.mu.Unlock()
			select {
			case <-ch:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-c.closeCh:
				return nil, ErrClosed
			}
		}
		if c.isClosed() {
			r.mu.Unlock()
			return nil, ErrClosed
		}
		r.running = true
		r.wg.Add(1)
		r.mu.Unlock()

		err := c.attempt(ctx)

		r.mu.Lock()
		r.running = false
		r.broadcast()
		r.mu.Unlock()
		r.wg.Done()
		if err != nil {
			if c.isClosed() {
				return nil, ErrClosed
			}
			if c.opts.reconnect == nil {
				return nil, err
			}
			// Reconnect mode: keep waiting for the background loop,
			// bounded by the caller's context.
			r.kick(c)
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
		}
	}
}

// kick starts the background loop unless an attempt is already running.
func (r *reconnector) kick(c *Conn) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.running || c.isClosed() {
		return
	}
	r.running = true
	if r.changed == nil {
		r.changed = make(chan struct{})
	}
	r.wg.Add(1)
	go r.loop(c)
}

func (r *reconnector) loop(c *Conn) {
	defer r.wg.Done()
	for attempt := 1; ; attempt++ {
		if r.done(c) {
			return
		}
		t := time.NewTimer(c.opts.reconnect(attempt))
		select {
		case <-t.C:
		case <-c.closeCh:
			t.Stop()
			r.finish()
			return
		}
		ctx, cancel := context.WithTimeout(c.handlerCtx, c.attemptTimeout())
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

// done ends the loop when a live session exists or the connection is
// closed. The check runs under r.mu, so a session dying right after it
// finds running == false and kick starts a new loop.
func (r *reconnector) done(c *Conn) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if s, _ := c.liveSession(); s == nil && !c.isClosed() {
		return false
	}
	r.running = false
	r.broadcast()
	return true
}

func (r *reconnector) finish() {
	r.mu.Lock()
	r.running = false
	r.broadcast()
	r.mu.Unlock()
}

func (c *Conn) attemptTimeout() time.Duration {
	if c.opts.requestTimeout > 0 {
		return c.opts.requestTimeout
	}
	return DefaultRequestTimeout
}

// liveSession returns the current session if it is alive, or ErrClosed.
func (c *Conn) liveSession() (*session, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, ErrClosed
	}
	if c.sess != nil && !c.sess.isDead() {
		return c.sess, nil
	}
	return nil, nil
}

// attempt dials, restores the registrations on the new session and
// installs it. Registration changes are blocked meanwhile.
func (c *Conn) attempt(ctx context.Context) error {
	s, err := c.dial(ctx)
	if err != nil {
		return err
	}
	c.regLock.Lock()
	restoreErr := c.restore(ctx, s)
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		c.regLock.Unlock()
		s.close(ErrClosed)
		return ErrClosed
	}
	if s.isDead() {
		c.mu.Unlock()
		c.regLock.Unlock()
		return ErrConnectionLost
	}
	reconnected := c.everConnected
	c.everConnected = true
	c.sess = s
	c.mu.Unlock()
	c.regLock.Unlock()
	c.cacheReset()
	if reconnected && c.opts.onReconnect != nil {
		go c.opts.onReconnect(c, restoreErr)
	}
	return nil
}

// lost is called by the reader of a session that ended.
func (c *Conn) lost(s *session, err error) {
	if c.isClosed() {
		return
	}
	c.mu.Lock()
	current := c.sess == s
	c.mu.Unlock()
	if !current {
		return
	}
	if c.opts.onDisconnect != nil {
		go c.opts.onDisconnect(c, err)
	}
	if c.opts.reconnect != nil {
		c.recon.kick(c)
	}
}

// restore re-creates every registration on session s. It runs with the
// registration lock held exclusively, before s becomes current.
func (c *Conn) restore(ctx context.Context, s *session) error {
	c.reg.mu.Lock()
	objects := make([]*Object, 0, len(c.reg.objects))
	for o := range c.reg.objects {
		objects = append(objects, o)
	}
	listeners := make([]*Listener, 0, len(c.reg.listeners))
	for l := range c.reg.listeners {
		listeners = append(listeners, l)
	}
	subscribers := make([]*Subscriber, 0, len(c.reg.subscribers))
	for sub := range c.reg.subscribers {
		subscribers = append(subscribers, sub)
	}
	c.reg.mu.Unlock()

	var errs []error
	for _, o := range objects {
		o.setActive(false)
		id, err := c.addObject(ctx, s, o.path, o.sig, true, o)
		if err != nil {
			o.bind.clear()
			errs = append(errs, opError("restore object", o.path, "", err))
			continue
		}
		o.bind.set(s, id)
	}
	// Listeners first: the object watcher must be in place before path
	// subscriptions are looked up.
	for _, l := range listeners {
		if err := l.register(ctx, s); err != nil {
			l.bind.clear()
			errs = append(errs, opError("restore listener", "", "", err))
		}
	}
	for _, sub := range subscribers {
		if err := sub.restore(ctx, s); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// registration runs fn on the current live session with the
// registration lock held shared, so that it cannot interleave with a
// restore.
func (c *Conn) registration(ctx context.Context, fn func(s *session) error) error {
	s, err := c.session(ctx)
	if err != nil {
		return err
	}
	c.regLock.RLock()
	defer c.regLock.RUnlock()
	if cur, _ := c.liveSession(); cur != s {
		return ErrConnectionLost
	}
	return fn(s)
}

// removal drops an entry from the registry (forget, may be nil) and runs
// fn on the current session if there is one, both under the shared
// registration lock so that no restore can re-create the entry in
// between. Without a live connection there is nothing to remove on the
// daemon side.
func (c *Conn) removal(forget func(), fn func(s *session) error) error {
	c.regLock.RLock()
	defer c.regLock.RUnlock()
	if forget != nil {
		c.reg.mu.Lock()
		forget()
		c.reg.mu.Unlock()
	}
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

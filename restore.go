package ubusio

import (
	"context"
	"errors"
	"slices"
	"sync"
)

// Defaults for WithRestoreRetry.
const (
	DefaultRestoreAttempts = 8
)

// WithRestoreRetry sets how registrations that could not be restored
// after a reconnect are retried: up to attempts further tries, waiting
// backoff(n) before try n (default 8 tries, exponential from 200ms to
// 10s). Only registrations are retried (objects, event listeners,
// the monitor, subscribers and path subscriptions), never calls. Permission errors
// and invalid names are not retried. The same applies to a watched path
// whose subscription fails when its object appears.
func WithRestoreRetry(attempts int, backoff Backoff) Option {
	return func(o *options) {
		if attempts >= 0 {
			o.restoreAttempts = attempts
		}
		if backoff != nil {
			o.restoreBackoff = backoff
		}
	}
}

// RestoreFailure describes a registration that is not active on the
// current connection because restoring it after a reconnect failed, or a
// watched path whose subscription failed when its object appeared.
type RestoreFailure struct {
	// Kind is "object", "listener", "monitor", "subscriber" or
	// "subscription".
	Kind string
	// Name is the object path, the listener's patterns or the
	// subscribed path (empty for a subscriber object).
	Name string
	// Err is the last error.
	Err error
	// Attempts counts the tries so far, the first restore included.
	Attempts int
	// GaveUp is set once the failure is no longer retried (permanent
	// error or retries exhausted); the registration stays inactive until
	// the next reconnect or until it is closed and created again.
	GaveUp bool
}

// RestoreStatus returns the registrations that are currently not
// restored on the connection. It is empty when everything is active.
// A registration that its owner closed is no longer listed.
func (c *Conn) RestoreStatus() []RestoreFailure {
	c.restoreMu.Lock()
	defer c.restoreMu.Unlock()
	out := make([]RestoreFailure, 0, len(c.restoreFailed))
	live := make([]*restoreItem, 0, len(c.restoreFailed))
	for _, it := range c.restoreFailed {
		if !it.alive() {
			continue // closed by its owner since: nothing left to restore
		}
		live = append(live, it)
		out = append(out, it.status())
	}
	c.restoreFailed = live
	return out
}

// restoreItem is one registration to (re)create on a session.
type restoreItem struct {
	kind, name string
	// op is the operation lock of the registration.
	op ctxMutex
	// alive reports whether the registration still exists (not closed).
	alive func() bool
	// done reports whether it is already active on s.
	done  func(s *session) bool
	retry func(ctx context.Context, s *session) error

	mu       sync.Mutex
	err      error
	attempts int
	gaveUp   bool
}

func (it *restoreItem) status() RestoreFailure {
	it.mu.Lock()
	defer it.mu.Unlock()
	return RestoreFailure{Kind: it.kind, Name: it.name, Err: it.err, Attempts: it.attempts, GaveUp: it.gaveUp}
}

// run (re)creates the registration unless it was closed. It reports
// false if that failed.
func (it *restoreItem) run(ctx context.Context, s *session) bool {
	err := it.op.Lock(ctx)
	if err == nil {
		defer it.op.Unlock()
		if !it.alive() {
			return true
		}
		err = it.retry(ctx, s)
	}
	it.record(err)
	return err == nil
}

// record counts a try that ended with err; a permanent error ends the
// retries.
func (it *restoreItem) record(err error) (attempts int) {
	it.mu.Lock()
	defer it.mu.Unlock()
	it.attempts++
	it.err = err
	if err != nil && permanent(err) {
		it.gaveUp = true
	}
	return it.attempts
}

func (it *restoreItem) giveUp() {
	it.mu.Lock()
	it.gaveUp = true
	it.mu.Unlock()
}

func permanent(err error) bool {
	return errors.Is(err, StatusPermissionDenied) || errors.Is(err, ErrInvalidName)
}

func joinFailures(items []*restoreItem) error {
	var errs []error
	for _, it := range items {
		st := it.status()
		errs = append(errs, opError("restore "+st.Kind, st.Name, "", st.Err))
	}
	return errors.Join(errs...)
}

func (c *Conn) setRestoreStatus(items []*restoreItem) {
	c.restoreMu.Lock()
	c.restoreFailed = items
	c.restoreMu.Unlock()
}

// addRestoreFailure lists it in RestoreStatus, unless it is listed.
func (c *Conn) addRestoreFailure(it *restoreItem) {
	c.restoreMu.Lock()
	defer c.restoreMu.Unlock()
	for _, listed := range c.restoreFailed {
		if listed == it {
			return
		}
	}
	c.restoreFailed = append(c.restoreFailed, it)
}

// dropRestoreFailures removes resolved from RestoreStatus. Other entries
// stay: the failures of a repair and of path subscriptions retried on the
// same session are listed together.
func (c *Conn) dropRestoreFailures(resolved ...*restoreItem) {
	if len(resolved) == 0 {
		return
	}
	c.restoreMu.Lock()
	defer c.restoreMu.Unlock()
	kept := make([]*restoreItem, 0, len(c.restoreFailed))
	for _, it := range c.restoreFailed {
		if !slices.Contains(resolved, it) {
			kept = append(kept, it)
		}
	}
	c.restoreFailed = kept
}

// restore re-creates every registration on session s and returns those
// that failed. It runs with the registration lock held exclusively,
// before s becomes current.
func (c *Conn) restore(ctx context.Context, s *session) []*restoreItem {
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
	mon := c.reg.monitor
	c.reg.mu.Unlock()

	var items []*restoreItem
	for _, o := range objects {
		o.setActive(false)
		o.bind.clear()
		items = append(items, &restoreItem{
			kind: "object", name: o.path, op: o.op,
			alive: func() bool { return !o.removed.Load() },
			done:  func(s *session) bool { _, ok := o.bind.idOn(s); return ok },
			retry: func(ctx context.Context, s *session) error {
				id, err := c.addObject(ctx, s, o.path, o.sig, true, o)
				if err == nil {
					o.bind.set(s, id)
				}
				return err
			},
		})
	}
	// Listeners before subscribers: the object watcher must be in place
	// before path subscriptions are looked up.
	for _, l := range listeners {
		l.bind.clear()
		items = append(items, &restoreItem{
			kind: "listener", name: joinPatterns(l.patterns), op: l.op,
			alive: func() bool { return !l.closed.Load() },
			done:  func(s *session) bool { _, ok := l.bind.idOn(s); return ok },
			retry: l.register,
		})
	}
	if mon != nil {
		mon.bind.clear()
		items = append(items, &restoreItem{
			kind:  "monitor",
			op:    c.monOp,
			alive: func() bool { return !mon.closed.Load() },
			done:  func(s *session) bool { _, ok := mon.bind.idOn(s); return ok },
			retry: mon.registerLocked,
		})
	}
	for _, sub := range subscribers {
		sub.bind.clear()
		paths := sub.prepare()
		items = append(items, &restoreItem{
			kind:  "subscriber",
			op:    sub.op,
			alive: func() bool { return !sub.closed.Load() },
			done:  func(s *session) bool { _, ok := sub.bind.idOn(s); return ok },
			retry: sub.register,
		})
		for _, p := range paths {
			it := &restoreItem{
				kind: "subscription", name: p.path, op: sub.changes,
				alive: func() bool { return !sub.closed.Load() && sub.pathPending(p) },
				done:  func(*session) bool { return false },
				retry: func(ctx context.Context, s *session) error { return sub.trySubscribeOn(ctx, s, p) },
			}
			// A retry triggered by the target appearing reports on the
			// same entry, and its success removes it.
			sub.mu.Lock()
			p.failure = it
			sub.mu.Unlock()
			items = append(items, it)
		}
	}

	var failed []*restoreItem
	for _, it := range items {
		if !it.run(ctx, s) {
			failed = append(failed, it)
		}
	}
	return failed
}

func joinPatterns(p []string) string {
	out := ""
	for i, s := range p {
		if i > 0 {
			out += ","
		}
		out += s
	}
	return out
}

// startRepair retries failed registrations on session s in the
// background.
func (r *reconnector) startRepair(c *Conn, s *session, items []*restoreItem) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if c.registrable() != nil {
		return
	}
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		c.repair(s, items)
	}()
}

func (c *Conn) repair(s *session, items []*restoreItem) {
	pending := items
	for attempt := 1; attempt <= c.opts.restoreAttempts; attempt++ {
		var retry []*restoreItem
		for _, it := range pending {
			if !it.status().GaveUp {
				retry = append(retry, it)
			}
		}
		if len(retry) == 0 {
			break
		}
		// If the session ends, the next one restores everything again.
		if !c.pause(c.opts.restoreBackoff, attempt, s.readerDone) {
			return
		}
		ctx, cancel := context.WithTimeout(c.reconnectCtx, c.attemptTimeout())
		if c.regSem.RLock(ctx) != nil {
			cancel()
			return
		}
		if cur, _ := c.liveSession(); cur != s {
			c.regSem.RUnlock()
			cancel()
			return
		}
		var still []*restoreItem
		for _, it := range pending {
			if !it.alive() || it.done(s) {
				continue
			}
			if it.status().GaveUp || !it.run(ctx, s) {
				still = append(still, it)
			}
		}
		c.regSem.RUnlock()
		cancel()
		var resolved []*restoreItem
		for _, it := range pending {
			if !slices.Contains(still, it) {
				resolved = append(resolved, it)
			}
		}
		c.dropRestoreFailures(resolved...)
		pending = still
		if len(pending) == 0 {
			return
		}
	}
	for _, it := range pending {
		it.giveUp()
	}
}

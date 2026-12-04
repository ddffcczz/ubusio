package ubusio

import (
	"context"
	"errors"
	"sync"
	"time"
)

// Changes of a registration at ubusd are owned by the library. Once one
// is started it is carried through under the connection's context; the
// caller's context bounds only how long the caller waits for it. A
// creation the caller gave up on is undone, a removal goes on.
//
// Every registration has an operation lock (the monitor slot is shared
// and uses Conn.monOp) held while it is created, restored, repaired or
// removed, so that these never overlap. Whoever holds it reads the closed
// flag first: a closed registration is not (re)created, and the removal
// that follows a creation in progress sees its result.

// compensateTimeout bounds the removal of what a failed or abandoned
// registration may have left at ubusd.
const compensateTimeout = 2 * time.Second

// spawn runs fn in a goroutine that teardown waits for. fn must not run
// user code and must end once the connection is closed. It reports false,
// without running fn, if the connection is closed.
func (c *Conn) spawn(fn func()) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.life == lifeClosed {
		return false
	}
	c.bg.Add(1)
	go func() {
		defer c.bg.Done()
		fn()
	}()
	return true
}

// opContext is the context of a registration change started for a caller
// with context ctx. It ends with the connection. Neither cancelling ctx
// nor its deadline cuts the change short: each request of it gets the
// request timeout as usual. Only a deadline later than that extends it, to
// what the caller is prepared to wait for.
func (c *Conn) opContext(ctx context.Context) (context.Context, context.CancelFunc) {
	t := c.opts.requestTimeout
	if d, ok := ctx.Deadline(); ok && t > 0 && time.Until(d) > t {
		return context.WithDeadline(c.closedCtx, d)
	}
	return context.WithCancel(c.closedCtx)
}

// cleanupContext bounds the removal of leftovers of a registration that
// failed on session s. A session that is still being restored is
// discarded as a whole when reconnecting ends, so there is nothing to
// clean up then.
func (c *Conn) cleanupContext(s *session) (context.Context, context.CancelFunc) {
	parent := c.closedCtx
	if cur, _ := c.liveSession(); cur != s {
		parent = c.reconnectCtx
	}
	return context.WithTimeout(parent, compensateTimeout)
}

// creation describes a new registration.
type creation struct {
	// op is the operation lock of the registration.
	op ctxMutex
	// run creates it on session s and records it in the registry.
	run func(ctx context.Context, s *session) error
	// abandon marks it closed when the caller stops waiting. It must not
	// block.
	abandon func()
	// undo removes what run created for a caller that gave up; op held.
	undo func(ctx context.Context, s *session)
	// quiesce, if set, stops ubusd from routing to a registration that was
	// completed after Shutdown started, as unregisterAll does for the
	// others; op held.
	quiesce func(ctx context.Context, s *session)
}

// create makes a new registration on the current session. ctx, or the
// default request timeout if it has no deadline, bounds the whole call:
// the wait for a connection, for the registration lock and for the
// result.
func (c *Conn) create(ctx context.Context, cr creation) error {
	ctx, release := c.withTimeout(ctx)
	defer release()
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
	err = c.registrable()
	if err == nil {
		if cur, _ := c.liveSession(); cur != s {
			err = ErrConnectionLost
		}
	}
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		c.regSem.RUnlock()
		return err
	}

	var (
		mu                  sync.Mutex
		finished, abandoned bool
		result              error
		done                = make(chan struct{})
	)
	// The creation as a whole is outstanding work for Shutdown, also
	// between its requests.
	finish, err := c.countWork()
	if err != nil {
		c.regSem.RUnlock()
		return err
	}
	opctx, cancel := c.opContext(ctx)
	// A change nobody waits for any more does not queue behind others.
	queue, unqueue := context.WithCancel(opctx)
	started := c.spawn(func() {
		defer close(done)
		defer finish()
		defer c.regSem.RUnlock()
		defer cancel()
		defer unqueue()
		if err := cr.op.Lock(queue); err != nil {
			mu.Lock()
			finished, result = true, c.closedOr(err)
			mu.Unlock()
			return
		}
		defer cr.op.Unlock()
		err := cr.run(opctx, s)
		undo := func() {
			uctx, ucancel := c.opContext(context.Background())
			defer ucancel()
			cr.undo(uctx, s)
		}
		if err != nil {
			err = c.closedOr(err)
		} else if cr.quiesce != nil && c.draining() {
			// The registration was in flight when Shutdown started: it
			// completes, but Shutdown may have missed it.
			qctx, qcancel := c.opContext(context.Background())
			cr.quiesce(qctx, s)
			qcancel()
		}
		mu.Lock()
		defer mu.Unlock()
		finished, result = true, err
		if abandoned && err == nil {
			undo()
		}
	})
	if !started {
		unqueue()
		cancel()
		finish()
		c.regSem.RUnlock()
		return ErrClosed
	}
	select {
	case <-done:
		return result
	case <-ctx.Done():
	}
	mu.Lock()
	if finished {
		mu.Unlock()
		<-done
		return result
	}
	abandoned = true
	cr.abandon()
	mu.Unlock()
	unqueue()
	if t := c.opts.requestTimeout; t > 0 {
		// Nobody waits any more: do not go on for as long as the
		// caller's deadline would have allowed.
		time.AfterFunc(t, cancel)
	}
	return ctx.Err()
}

// closedOr returns ErrClosed if the connection is closed, else err: a
// change cut short by Close fails like any pending request.
func (c *Conn) closedOr(err error) error {
	if c.closedCtx.Err() != nil {
		return ErrClosed
	}
	return err
}

// remover makes the removal of one registration a single operation that
// all callers of Close wait for.
type remover struct {
	mu  sync.Mutex
	cur *removalRun
}

type removalRun struct {
	done chan struct{}
	err  error // valid once done is closed
}

func (r *removalRun) failed() bool {
	select {
	case <-r.done:
		return r.err != nil
	default:
		return false
	}
}

// remove runs fn, which removes a closed registration from ubusd, with op
// held, and waits for it as long as ctx allows. A removal in progress or
// done is joined, a failed one is tried again. Losing the connection
// removes the registration too.
func (c *Conn) remove(ctx context.Context, r *remover, op ctxMutex, fn func(ctx context.Context) error) error {
	r.mu.Lock()
	run := r.cur
	if run == nil || run.failed() {
		run = &removalRun{done: make(chan struct{})}
		opctx, cancel := c.opContext(ctx)
		next := run
		started := c.spawn(func() {
			defer close(next.done)
			defer cancel()
			err := op.Lock(opctx)
			if err == nil {
				err = fn(opctx)
				op.Unlock()
			}
			if c.closedCtx.Err() != nil || errors.Is(err, ErrConnectionLost) || errors.Is(err, ErrClosed) {
				err = nil
			}
			next.err = err
		})
		if !started {
			cancel()
			r.mu.Unlock()
			return nil
		}
		r.cur = run
	}
	r.mu.Unlock()
	select {
	case <-run.done:
		return run.err
	case <-ctx.Done():
	}
	select {
	case <-run.done:
		return run.err
	default:
		return ctx.Err()
	}
}

// leftBehind reports whether a failure to remove something still leaves it
// at ubusd: not if ubusd answered or the session is gone.
func leftBehind(err error) bool {
	var st Status
	return err != nil && !errors.As(err, &st) &&
		!errors.Is(err, ErrConnectionLost) && !errors.Is(err, ErrClosed)
}

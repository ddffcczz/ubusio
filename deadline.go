package ubusio

import (
	"context"
	"time"
)

// A request whose context has no deadline gets the default request
// timeout. Deriving a context for every request would arm and stop a
// timer each time, so the end of that timeout travels next to the
// caller's context as "until" (zero: no default timeout applies), a
// context is derived only where something has to block, and requests
// waiting for replies are woken by one timer per session.

// defaultUntil is the end of the default request timeout for a request
// made with ctx, or zero if it does not apply.
func (c *Conn) defaultUntil(ctx context.Context) time.Time {
	if _, ok := ctx.Deadline(); ok || c.opts.requestTimeout <= 0 {
		return time.Time{}
	}
	return time.Now().Add(c.opts.requestTimeout)
}

// expired is ctx.Err of a request: the error of ctx, or that of its
// default timeout.
func expired(ctx context.Context, until time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !until.IsZero() && !time.Now().Before(until) {
		return context.DeadlineExceeded
	}
	return nil
}

// bounded returns a context that also ends at until, for the places that
// block on something else than a reply.
func bounded(ctx context.Context, until time.Time) (context.Context, context.CancelFunc) {
	if until.IsZero() {
		return ctx, func() {}
	}
	return context.WithDeadline(ctx, until)
}

// watchLocked makes sure the session's timer fires no later than until;
// s.mu held. Default timeouts all have the same length, so the timer is
// usually armed already and a request costs no timer operation.
func (s *session) watchLocked(until time.Time) {
	if until.IsZero() || !s.timerAt.IsZero() && !until.Before(s.timerAt) {
		return
	}
	s.timerAt = until
	if s.timer == nil {
		s.timer = time.AfterFunc(time.Until(until), s.expireRequests)
	} else {
		s.timer.Reset(time.Until(until))
	}
}

// expireRequests wakes the requests whose default timeout has passed and
// arms the timer for the next one.
func (s *session) expireRequests() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dead {
		return
	}
	now := time.Now()
	s.timerAt = time.Time{}
	var next time.Time
	for _, r := range s.reqs {
		switch {
		case r.until.IsZero():
		case !now.Before(r.until):
			r.wake()
		case next.IsZero() || r.until.Before(next):
			next = r.until
		}
	}
	s.watchLocked(next)
}

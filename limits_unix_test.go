//go:build unix

package ubusio

import (
	"context"
	"errors"
	"testing"
)

// Every owed reply that is not written is counted exactly once, whether
// it overflowed the queue or was discarded when the session or the
// connection ended.
func TestDroppedRepliesExact(t *testing.T) {
	for _, end := range []string{"close", "session lost"} {
		t.Run(end, func(t *testing.T) {
			srv := startServer(t)
			c := dialT(t, srv)
			s := c.sessionNow()
			s.wlock <- struct{}{} // the writer cannot write
			f := c.statusFrame(1, 2000, 3000, StatusNotFound)
			s.sendReply(f)
			waitFor(t, func() bool {
				s.out.mu.Lock()
				defer s.out.mu.Unlock()
				return s.out.frames == 0 // taken by the writer
			})
			for i := 0; i < outboxLimit+44; i++ {
				s.sendReply(f)
			}
			if got := c.Stats().DroppedReplies; got != 44 {
				t.Fatalf("overflow: %d", got)
			}
			if end == "close" {
				within(t, quick, "Close", func() { c.Close() })
			} else {
				s.close(ErrConnectionLost)
			}
			// Overflow, the queued ones and the one being written.
			const want = 44 + outboxLimit + 1
			waitFor(t, func() bool { return c.Stats().DroppedReplies >= want })
			s.sendReply(f) // after the end
			c.Close()
			if got := c.Stats().DroppedReplies; got != want+1 {
				t.Fatalf("total %d, want %d", got, want+1)
			}
			c.worker.work.mu.Lock()
			defer c.worker.work.mu.Unlock()
			if c.worker.work.n != 0 {
				t.Fatalf("%d units of work left", c.worker.work.n)
			}
		})
	}
}

// A reply that is written is not counted, and an overload refusal counts
// as OverloadedCalls only unless its reply is lost.
func TestOverloadIsNotADroppedReply(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv, WithHandlerWorkers(1, 1))
	other := dialT(t, srv)
	obj, started, release := heldObject(t, c, "svc")
	id := obj.ID()
	go other.CallID(ctx, id, "m", nil)
	await(t, started, "handler")
	go other.CallID(ctx, id, "m", nil) // fills the queue
	waitFor(t, func() bool { return len(c.worker.jobs) == 1 })
	if _, err := other.CallID(ctx, id, "m", nil); !errors.Is(err, StatusNoMemory) {
		t.Fatalf("got %v", err)
	}
	st := c.Stats()
	if st.OverloadedCalls != 1 || st.DroppedReplies != 0 {
		t.Fatalf("%+v", st)
	}
	release()
}

// The reply limits apply to listings only, not to the lookup of one exact
// path (nor to the calls that need it).
func TestReplyLimitsDoNotApplyToExactPath(t *testing.T) {
	srv := startServer(t)
	server := dialT(t, srv)
	if _, err := server.AddObject(ctxT(t), "exact.path", []Method{{Name: "m", Handler: func(context.Context, *Request) error { return nil }}}); err != nil {
		t.Fatal(err)
	}
	c := dialT(t, srv, WithReplyLimits(1, 1))
	if _, err := c.Lookup(ctxT(t), "exact.path"); err != nil {
		t.Fatalf("exact lookup: %v", err)
	}
	if _, err := c.Call(ctxT(t), "exact.path", "m", nil); err != nil {
		t.Fatalf("call by path: %v", err)
	}
	if _, err := c.Objects(ctxT(t), "exact.path"); err != nil {
		t.Fatalf("exact listing: %v", err)
	}
	if _, err := c.Objects(ctxT(t), "exact.*"); !errors.Is(err, ErrTooManyReplies) {
		t.Fatalf("wildcard listing: %v", err)
	}
}

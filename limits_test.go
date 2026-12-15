package ubusio

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
)

// Call stops at the second reply instead of buffering the stream.
func TestCallStopsAtSecondReply(t *testing.T) {
	srv := startServer(t)
	peer := newRawPeer(t, srv)
	objID := peer.addObject("many")
	c := dialT(t, srv)
	done := make(chan struct{})
	go func() {
		defer close(done)
		inv := peer.recv()
		for i := range 500 {
			peer.replyData(inv, blobmsg.Table{{Name: "i", Value: int32(i)}})
		}
		peer.replyStatus(inv, StatusOK)
	}()
	defer func() { <-done }()
	_, err := c.CallID(ctxT(t), objID, "m", nil)
	if !errors.Is(err, ErrMultipleReplies) {
		t.Fatalf("got %v", err)
	}
	// Late replies of the abandoned request are discarded and their
	// budget returned.
	waitFor(t, func() bool { return c.Stats().BufferedBytes == 0 })
}

func TestCallManyLimits(t *testing.T) {
	srv := startServer(t)
	peer := newRawPeer(t, srv)
	objID := peer.addObject("many")
	c := dialT(t, srv, WithReplyLimits(10, 0))
	serve := func(n int, size int) {
		inv := peer.recv()
		for range n {
			peer.replyData(inv, blobmsg.Table{{Name: "s", Value: strings.Repeat("x", size)}})
		}
		peer.replyStatus(inv, StatusOK)
	}
	go serve(10, 1)
	got, err := c.CallIDMany(ctxT(t), objID, "m", nil)
	if err != nil || len(got) != 10 {
		t.Fatalf("at the limit: %d %v", len(got), err)
	}
	go serve(11, 1)
	got, err = c.CallIDMany(ctxT(t), objID, "m", nil)
	if !errors.Is(err, ErrTooManyReplies) || len(got) != 10 {
		t.Fatalf("over the count limit: %d %v", len(got), err)
	}

	c2 := dialT(t, srv, WithReplyLimits(0, 10<<10))
	go serve(3, 4<<10)
	got, err = c2.CallIDMany(ctxT(t), objID, "m", nil)
	if !errors.Is(err, ErrTooManyReplies) || len(got) != 2 {
		t.Fatalf("over the byte limit: %d %v", len(got), err)
	}
}

func TestNotifyWaitLimits(t *testing.T) {
	srv := startServer(t)
	pub := dialT(t, srv, WithReplyLimits(1, 0))
	subc := dialT(t, srv)
	ctx := ctxT(t)
	obj, err := pub.AddObject(ctx, "svc", nil)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		s, err := subc.NewSubscriber(ctx, func(ctx context.Context, r *Request) error {
			return r.Reply(map[string]any{"a": 1})
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Subscribe(ctx, "svc"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := obj.NotifyWait(ctx, "x", nil); !errors.Is(err, ErrTooManyReplies) {
		t.Fatalf("got %v", err)
	}
}

// A connection-wide budget caps what is buffered across requests.
func TestMemoryBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		peer := newRawPeerPipe(t, srv)
		objID := peer.addObject("big")
		// The budget is raised to one maximum-size message plus headroom.
		c := dialPipeT(t, n, WithMemoryBudget(1))
		limit := int(c.budget.limit)
		if limit < DefaultMaxMessageSize {
			t.Fatalf("budget %d below one message", limit)
		}
		sent := make(chan struct{})
		go func() {
			inv := peer.recv()
			chunk := strings.Repeat("x", 256<<10)
			for range 8 { // ~2 MiB, more than the budget
				peer.replyData(inv, blobmsg.Table{{Name: "s", Value: chunk}})
			}
			peer.replyStatus(inv, StatusOK)
			close(sent)
		}()
		release := make(chan struct{})
		go func() { <-sent; time.Sleep(200 * time.Millisecond); close(release) }()
		replies := 0
		err := c.CallIDEach(ctxT(t), objID, "m", nil, func(blobmsg.Table) error {
			if replies == 0 {
				<-release // let the rest pile up
			}
			replies++
			return nil
		})
		if !errors.Is(err, ErrMemoryBudget) {
			t.Fatalf("got %v after %d replies", err, replies)
		}
		st := c.Stats()
		if st.BudgetExceeded == 0 {
			t.Fatal("budget refusal not counted")
		}
		requireSettled(t, func() bool { return c.Stats().BufferedBytes == 0 }, "buffered bytes not released after the budget refusal")

		// The connection still works.
		go func() {
			inv := peer.recv()
			peer.replyStatus(inv, StatusOK)
		}()
		if _, err := c.CallID(ctxT(t), objID, "m", nil); err != nil {
			t.Fatal(err)
		}
	})
}

// Events beyond the budget are dropped and counted.
func TestMemoryBudgetEvents(t *testing.T) {
	srv := startServer(t)
	a := dialT(t, srv, WithMemoryBudget(1), WithHandlerWorkers(1, 1024))
	b := dialT(t, srv)
	ctx := ctxT(t)
	block := make(chan struct{})
	l, err := a.Listen(ctx, func(Event) { <-block }, "e")
	if err != nil {
		t.Fatal(err)
	}
	payload := map[string]any{"s": strings.Repeat("x", 200<<10)}
	for range 12 { // ~2.4 MiB queued behind a blocked handler
		if err := b.Send(ctx, "e", payload); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, func() bool { return l.Dropped() > 0 })
	if a.Stats().BufferedBytes > a.budget.limit {
		t.Fatal("budget exceeded")
	}
	close(block)
	waitFor(t, func() bool { return a.Stats().BufferedBytes == 0 })
}

// Listings are bounded by WithReplyLimits like call results.
func TestObjectsRespectReplyLimits(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	reg := dialT(t, srv)
	for i := range 30 {
		if _, err := reg.AddObject(ctx, "list."+strings.Repeat("a", 5)+string(rune('a'+i%26))+string(rune('a'+i/26)), nil); err != nil {
			t.Fatal(err)
		}
	}
	// At the limit: fine.
	c := dialT(t, srv, WithReplyLimits(30, 0))
	if objs, err := c.Objects(ctx, "list.*"); err != nil || len(objs) != 30 {
		t.Fatalf("at the limit: %d %v", len(objs), err)
	}
	// One over: the objects received so far come with the error.
	c = dialT(t, srv, WithReplyLimits(29, 0))
	objs, err := c.Objects(ctx, "list.*")
	if !errors.Is(err, ErrTooManyReplies) || len(objs) != 29 {
		t.Fatalf("count limit: %d %v", len(objs), err)
	}
	// The byte limit.
	c = dialT(t, srv, WithReplyLimits(1000, 300))
	objs, err = c.Objects(ctx, "")
	if !errors.Is(err, ErrTooManyReplies) || len(objs) == 0 || len(objs) >= 30 {
		t.Fatalf("byte limit: %d %v", len(objs), err)
	}
	// A wildcard Lookup that would need more replies fails with it too,
	// and the connection stays usable.
	if _, err := c.Lookup(ctx, "list.*"); !errors.Is(err, ErrTooManyReplies) {
		t.Fatalf("lookup: %v", err)
	}
	if _, err := c.Objects(ctx, "list.aaaaaa"); err != nil {
		t.Fatalf("after the limit: %v", err)
	}
	waitFor(t, func() bool { return c.Stats().BufferedBytes == 0 })
}

func TestTooManyReplies(t *testing.T) {
	srv := startServer(t)
	peer := newRawPeer(t, srv)
	objID := peer.addObject("flood")
	// Tiny replies: the per-message overhead charged to the budget bounds
	// their number too.
	c := dialT(t, srv, WithMemoryBudget(1))
	go func() {
		inv := peer.recv()
		for i := range 6000 {
			peer.replyData(inv, blobmsg.Table{{Name: "i", Value: int32(i)}})
		}
		peer.replyStatus(inv, StatusOK)
	}()
	// Release the consumer only once the reader has hit the limit, so the
	// test does not depend on timing (it also runs under qemu).
	release := make(chan struct{})
	go func() {
		defer close(release)
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) && !func() bool {
			s, _ := c.liveSession()
			if s == nil {
				return false
			}
			s.mu.Lock()
			defer s.mu.Unlock()
			for _, r := range s.reqs {
				r.mu.Lock()
				failed := r.err != nil
				r.mu.Unlock()
				if failed {
					return true
				}
			}
			return false
		}() {
			time.Sleep(time.Millisecond)
		}
	}()
	n := 0
	err := c.CallIDEach(ctxT(t), objID, "m", nil, func(blobmsg.Table) error {
		if n == 0 {
			<-release
		}
		n++
		return nil
	})
	if !errors.Is(err, ErrMemoryBudget) {
		t.Fatalf("got %v after %d replies", err, n)
	}
}

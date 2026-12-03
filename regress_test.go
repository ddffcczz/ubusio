package ubusio

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
	"github.com/ddffcczz/ubusio/internal/fakeubusd"
)

func TestCloseFromHandler(t *testing.T) {
	srv := startServer(t)
	server := dialT(t, srv)
	client := dialT(t, srv)
	ctx := ctxT(t)
	closed := make(chan struct{})
	_, err := server.AddObject(ctx, "quit", []Method{{Name: "now", Handler: func(ctx context.Context, r *Request) error {
		server.Close()
		close(closed)
		return nil
	}}})
	if err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	client.Call(short, "quit", "now", nil) // the reply may or may not arrive
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close called from a handler did not return")
	}
}

func TestReconnectLoopSurvivesRepeatedLoss(t *testing.T) {
	srv := startServer(t)
	path := srv.Path()
	c := dialT(t, srv, fastBackoff())
	ctx := ctxT(t)
	if _, err := c.AddObject(ctx, "persist", nil); err != nil {
		t.Fatal(err)
	}
	// A pure server makes no requests: only the background loop can
	// bring it back, every time.
	for i := 0; i < 5; i++ {
		srv.Close()
		var err error
		if srv, err = fakeubusd.Listen(path); err != nil {
			t.Fatal(err)
		}
		cur := srv
		waitFor(t, func() bool { return cur.HasPath("persist") })
	}
	srv.Close()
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
		for i := 0; i < 6000; i++ {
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

func TestStaleSequenceQuarantine(t *testing.T) {
	s := newSession(&Conn{}, nil)
	r, err := s.newRequest(peerIs(0), nil, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	seq := r.seq
	s.removeRequest(r, false)
	s.mu.Lock()
	busy := s.busy(seq)
	s.mu.Unlock()
	if !busy {
		t.Fatal("abandoned sequence number reusable at once")
	}
	r2, _ := s.newRequest(peerIs(0), nil, time.Time{})
	s.removeRequest(r2, true)
	s.mu.Lock()
	busy = s.busy(r2.seq)
	s.mu.Unlock()
	if busy {
		t.Fatal("completed sequence number quarantined")
	}
}

func TestReplyBeforeCompleteOrdering(t *testing.T) {
	srv := startServer(t)
	server := dialT(t, srv)
	client := dialT(t, srv)
	ctx := ctxT(t)
	replied := make(chan error, 1)
	_, err := server.AddObject(ctx, "race", []Method{{Name: "m", Handler: func(ctx context.Context, r *Request) error {
		r.Defer()
		start := make(chan struct{})
		go func() { <-start; replied <- r.Reply(map[string]any{"x": 1}) }()
		go func() { <-start; r.Complete(nil) }()
		close(start)
		return nil
	}}})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		got, err := client.Call(ctx, "race", "m", nil)
		if err != nil {
			t.Fatal(err)
		}
		rerr := <-replied
		if rerr == nil && got == nil {
			t.Fatal("Reply succeeded but its data arrived after the status")
		}
		if rerr != nil && !errors.Is(rerr, ErrAlreadyCompleted) {
			t.Fatal(rerr)
		}
	}
}

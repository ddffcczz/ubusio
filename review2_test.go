package ubusio

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
	"github.com/ddffcczz/ubusio/internal/fakeubusd"
)

// Bug: NotifyWait issued while disconnected captured the object id of the
// old session and sent it on the new one (NOT_FOUND).
func TestNotifyAfterReconnectUsesNewID(t *testing.T) {
	srv := startServer(t)
	path := srv.Path()
	pub := dialT(t, srv, fastBackoff())
	ctx := ctxT(t)
	obj, err := pub.AddObject(ctx, "notifier", nil)
	if err != nil {
		t.Fatal(err)
	}
	oldID := obj.ID()
	srv.Close()
	waitFor(t, func() bool { return pub.ID() == 0 })

	type result struct {
		res []NotifyResult
		err error
	}
	done := make(chan result, 2)
	go func() {
		res, err := obj.NotifyWait(ctx, "ping", nil)
		done <- result{res, err}
	}()
	go func() {
		err := obj.Notify(ctx, "ping", nil)
		done <- result{nil, err}
	}()
	time.Sleep(50 * time.Millisecond) // both are waiting for the connection

	n, err := fakeubusd.Listen(path)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	for i := 0; i < 2; i++ {
		r := <-done
		if r.err != nil {
			t.Fatalf("notify after reconnect: %v", r.err)
		}
	}
	if obj.ID() == oldID {
		t.Fatal("id not renewed")
	}
}

// Bug: after Close, events already queued behind a blocked handler still
// ran once the handler returned.
func TestNoQueuedEventsAfterClose(t *testing.T) {
	srv := startServer(t)
	a := dialT(t, srv, WithHandlerWorkers(1, 16))
	b := dialT(t, srv)
	ctx := ctxT(t)
	release := make(chan struct{})
	var calls atomic.Int32
	_, err := a.Listen(ctx, func(Event) {
		if calls.Add(1) == 1 {
			<-release
		}
	}, "e")
	if err != nil {
		t.Fatal(err)
	}
	b.Send(ctx, "e", nil)
	waitFor(t, func() bool { return calls.Load() == 1 })
	b.Send(ctx, "e", nil)
	b.Send(ctx, "e", nil)
	time.Sleep(50 * time.Millisecond) // the second and third are queued
	a.Close()
	close(release)
	time.Sleep(100 * time.Millisecond)
	if got := calls.Load(); got != 1 {
		t.Fatalf("%d handler calls after Close, want 1", got)
	}
}

// Bug: a cancelled context was only noticed after every buffered reply
// had been processed.
func TestCancelStopsBufferedReplies(t *testing.T) {
	srv := startServer(t)
	peer := newRawPeer(t, srv)
	objID := peer.addObject("stream")
	c := dialT(t, srv)
	sent := make(chan struct{})
	go func() {
		inv := peer.recv()
		for i := 0; i < 200; i++ {
			peer.replyData(inv, blobmsg.Table{{Name: "i", Value: int32(i)}})
		}
		peer.replyStatus(inv, StatusOK)
		close(sent)
	}()
	cctx, cancel := context.WithCancel(ctxT(t))
	n := 0
	err := c.CallIDEach(cctx, objID, "m", nil, func(blobmsg.Table) error {
		n++
		if n == 1 {
			<-sent // all replies are buffered now
			time.Sleep(50 * time.Millisecond)
			cancel()
		}
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	if n != 1 {
		t.Fatalf("callback ran %d times after cancellation", n)
	}

	// CallMany returns what was collected together with the error.
	go func() {
		inv := peer.recv()
		peer.replyData(inv, blobmsg.Table{{Name: "i", Value: int32(0)}})
		// no status: the caller's context ends
	}()
	short, cancel2 := context.WithTimeout(ctxT(t), 200*time.Millisecond)
	defer cancel2()
	got, err := c.CallIDMany(short, objID, "m", nil)
	if !errors.Is(err, context.DeadlineExceeded) || len(got) != 1 {
		t.Fatalf("partial CallMany: %d replies, %v", len(got), err)
	}
}

//go:build unix

package ubusio

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
)

const testTimeout = 300 * time.Millisecond

// wantDefaultTimeout runs f and expects it to fail with the default
// request timeout: not before it, and not much later.
func wantDefaultTimeout(t *testing.T, f func() error) {
	t.Helper()
	start := time.Now()
	err := f()
	d := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) || d < testTimeout || d > testTimeout+quick {
		t.Errorf("got %v after %v", err, d)
	}
}

// One timer serves all requests of a session: it must fire for requests
// started at different times, again after it was idle, and for a request
// that follows answered ones.
func TestDefaultTimeoutSharedTimer(t *testing.T) {
	srv := startServer(t)
	peer := newRawPeer(t, srv)
	objID := peer.addObject("svc")
	c := dialT(t, srv, WithRequestTimeout(testTimeout))
	hang := func() error {
		_, err := c.CallID(context.Background(), objID, "m", nil)
		return err
	}

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			wantDefaultTimeout(t, hang)
		}()
		time.Sleep(testTimeout / 5)
		peer.recv()
	}
	wg.Wait()

	time.Sleep(testTimeout)
	wantDefaultTimeout(t, hang)
	peer.recv()

	// An answered request leaves the timer armed for an earlier time than
	// the next request needs.
	go func() { peer.replyStatus(peer.recv(), StatusOK) }()
	if err := hang(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(testTimeout / 2)
	wantDefaultTimeout(t, hang)
}

// A caller's own deadline replaces the default timeout.
func TestOwnDeadlineBeyondDefaultTimeout(t *testing.T) {
	srv := startServer(t)
	peer := newRawPeer(t, srv)
	objID := peer.addObject("svc")
	c := dialT(t, srv, WithRequestTimeout(50*time.Millisecond))
	go func() {
		inv := peer.recv()
		time.Sleep(200 * time.Millisecond)
		peer.replyStatus(inv, StatusOK)
	}()
	if _, err := c.CallID(ctxT(t), objID, "m", nil); err != nil {
		t.Fatal(err)
	}
}

// The default timeout ends a call whose callback outlasts it, even with
// further replies already received.
func TestDefaultTimeoutDuringCallEach(t *testing.T) {
	srv := startServer(t)
	peer := newRawPeer(t, srv)
	objID := peer.addObject("svc")
	c := dialT(t, srv, WithRequestTimeout(testTimeout))
	go func() {
		inv := peer.recv()
		peer.replyData(inv, blobmsg.Table{{Name: "n", Value: 1}})
		peer.replyData(inv, blobmsg.Table{{Name: "n", Value: 2}})
		peer.replyStatus(inv, StatusOK)
	}()
	seen := 0
	err := c.CallIDEach(context.Background(), objID, "m", nil, func(blobmsg.Table) error {
		seen++
		time.Sleep(testTimeout + 50*time.Millisecond)
		return nil
	})
	if !errors.Is(err, context.DeadlineExceeded) || seen != 1 {
		t.Fatalf("got %v after %d replies", err, seen)
	}
}

// The default timeout also bounds the wait for an in-flight slot.
func TestDefaultTimeoutWaitingForSlot(t *testing.T) {
	srv := startServer(t)
	peer := newRawPeer(t, srv)
	objID := peer.addObject("svc")
	c := dialT(t, srv, WithRequestTimeout(testTimeout), WithMaxInflight(1))
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	first := make(chan error, 1)
	go func() {
		_, err := c.CallID(ctx, objID, "m", nil)
		first <- err
	}()
	peer.recv() // the slot is taken
	wantDefaultTimeout(t, func() error {
		_, err := c.CallID(context.Background(), objID, "m", nil)
		return err
	})
	cancel()
	if err := recvErr(t, first, "first call"); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
}

// A write that has to wait ends at the default timeout, as does the wait
// for the write lock behind it.
func TestDefaultTimeoutBlockedWrite(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv, WithRequestTimeout(testTimeout), WithWriteTimeout(0))
	resume := srv.PauseRead()
	defer resume()
	big := blobmsg.Table{{Name: "s", Value: strings.Repeat("x", 900<<10)}}
	send := func() error {
		var err error
		for err == nil {
			err = c.Send(context.Background(), "big", big)
		}
		return err
	}
	res := make(chan error, 2)
	go func() { res <- send() }()
	go func() { res <- send() }()
	for range 2 {
		err := recvErr(t, res, "blocked send")
		// Part of a frame on the wire loses the session.
		if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, ErrConnectionLost) {
			t.Errorf("got %v", err)
		}
	}
}

// A write that had to wait leaves no deadline behind for later writes.
func TestWriteAfterBlockedWrite(t *testing.T) {
	srv := startServer(t)
	// The deadlines leave room for a slow run with the race detector.
	c := dialT(t, srv, WithWriteTimeout(4*time.Second))
	resume := srv.PauseRead()
	big := blobmsg.Table{{Name: "s", Value: strings.Repeat("x", 900<<10)}}
	res := make(chan error, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	go func() {
		var err error
		// More than the socket buffers hold.
		for i := 0; i < 4 && err == nil; i++ {
			err = c.Send(ctx, "big", big)
		}
		res <- err
	}()
	time.Sleep(200 * time.Millisecond)
	if len(res) != 0 {
		t.Fatal("the writes did not have to wait")
	}
	resume()
	if err := recvErr(t, res, "sends"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(4500 * time.Millisecond) // past both deadlines of those writes
	for range 3 {
		if err := c.Send(context.Background(), "small", nil); err != nil {
			t.Fatal(err)
		}
	}
}

// Nothing is sent for a context that is already done.
func TestDoneContextSendsNothing(t *testing.T) {
	srv := startServer(t)
	peer := newRawPeer(t, srv)
	objID := peer.addObject("svc")
	c := dialT(t, srv)
	done, cancel := context.WithCancel(context.Background())
	cancel()
	for range 20 {
		if _, err := c.CallID(done, objID, "m", nil); !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v", err)
		}
	}
	go func() { peer.replyStatus(peer.recv(), StatusOK) }()
	if _, err := c.CallID(ctxT(t), objID, "m", nil); err != nil {
		t.Fatal(err)
	}
	select {
	case m := <-peer.msgs:
		t.Fatalf("unexpected message of type %d", m.typ)
	case <-time.After(100 * time.Millisecond):
	}
}

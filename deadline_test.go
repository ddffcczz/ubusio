package ubusio

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
)

// One timer serves all requests of a session: it must fire for requests
// started at different times, again after it was idle, and for a request
// that follows answered ones.
func TestDefaultTimeoutSharedTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		peer := newRawPeerPipe(t, n.server())
		objID := peer.addObject("svc")
		c := dialPipeT(t, n, WithRequestTimeout(testTimeout))
		hang := func() error {
			_, err := c.CallID(context.Background(), objID, "m", nil)
			return err
		}

		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				wantDefaultTimeout(t, hang)
			})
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
	})
}

// A caller's own deadline replaces the default timeout.
func TestOwnDeadlineBeyondDefaultTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		peer := newRawPeerPipe(t, n.server())
		objID := peer.addObject("svc")
		c := dialPipeT(t, n, WithRequestTimeout(50*time.Millisecond))
		go func() {
			inv := peer.recv()
			time.Sleep(200 * time.Millisecond)
			peer.replyStatus(inv, StatusOK)
		}()
		if _, err := c.CallID(ctxT(t), objID, "m", nil); err != nil {
			t.Fatal(err)
		}
	})
}

// The default timeout ends a call whose callback outlasts it, even with
// further replies already received.
func TestDefaultTimeoutDuringCallEach(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		peer := newRawPeerPipe(t, n.server())
		objID := peer.addObject("svc")
		c := dialPipeT(t, n, WithRequestTimeout(testTimeout))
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
	})
}

// The default timeout also bounds the wait for an in-flight slot.
func TestDefaultTimeoutWaitingForSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		peer := newRawPeerPipe(t, n.server())
		objID := peer.addObject("svc")
		c := dialPipeT(t, n, WithRequestTimeout(testTimeout), WithMaxInflight(1))
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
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
	})
}

// Nothing is sent for a context that is already done.
func TestDoneContextSendsNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		peer := newRawPeerPipe(t, n.server())
		objID := peer.addObject("svc")
		c := dialPipeT(t, n)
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
	})
}

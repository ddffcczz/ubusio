package ubusio

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
)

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

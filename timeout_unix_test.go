//go:build unix

package ubusio

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
)

// Only the context of a handler that is running, or of a deferred request
// not yet completed, passes while draining.
func TestHandlerContextExpires(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv)
	caller := dialT(t, srv)
	done := make(chan context.Context, 1)
	deferred := make(chan *Request, 1)
	dctx := make(chan context.Context, 1)
	if _, err := c.AddObject(ctx, "svc", []Method{
		{Name: "quick", Handler: func(h context.Context, _ *Request) error { done <- h; return nil }},
		{Name: "later", Handler: func(h context.Context, r *Request) error { r.Defer(); dctx <- h; deferred <- r; return nil }},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := caller.Call(ctx, "svc", "quick", nil); err != nil {
		t.Fatal(err)
	}
	stale := <-done
	res := make(chan error, 1)
	go func() { _, err := caller.Call(ctx, "svc", "later", nil); res <- err }()
	r, open := <-deferred, <-dctx
	_, held, release := heldObject(t, c, "held")
	heldRes := make(chan error, 1)
	go func() { _, err := caller.Call(ctx, "held", "m", nil); heldRes <- err }()
	await(t, held, "handler")
	sres := shutdownAsync(c, ctx)
	waitFor(t, func() bool { return draining(c) })
	if _, err := c.Lookup(stale, "svc"); !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("call with the context of a returned handler: %v", err)
	}
	if _, err := c.Lookup(open, "svc"); err != nil {
		t.Fatalf("call for an open deferred request: %v", err)
	}
	if err := c.Shutdown(open); !errors.Is(err, ErrShutdownInHandler) {
		t.Fatalf("Shutdown for an open deferred request: %v", err)
	}
	staleRes := shutdownAsync(c, stale)
	pending(t, staleRes, "Shutdown with an old handler context")
	r.Complete(nil)
	if _, err := c.Lookup(open, "svc"); !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("call for a completed deferred request: %v", err)
	}
	release()
	for _, ch := range []chan error{sres, staleRes, res, heldRes} {
		if err := recvErr(t, ch, "result"); err != nil {
			t.Fatal(err)
		}
	}
}

// A done context interrupts a write the daemon does not read.
func TestContextInterruptsWrite(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv, WithWriteTimeout(0))
	resume := srv.PauseRead()
	defer resume()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	res := make(chan error, 1)
	big := blobmsg.Table{{Name: "s", Value: strings.Repeat("x", 900<<10)}}
	go func() {
		var err error
		for err == nil {
			err = c.Send(ctx, "big", big)
		}
		res <- err
	}()
	time.Sleep(200 * time.Millisecond)
	cancel()
	select {
	case <-res:
	case <-time.After(quick):
		t.Fatal("write not interrupted")
	}
}

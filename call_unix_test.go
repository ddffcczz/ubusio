//go:build unix

package ubusio

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
)

// A call whose lookup ran on a session that was replaced before the
// invocation, by a restarted daemon that gave the object a new id, must
// not invoke the old id on the new session and report an existing object
// as missing.
func TestCallLookupAndInvokeOnOneSession(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	var restarted atomic.Bool
	var c *Conn
	var obj *Object
	c = dialT(t, srv, quickBackoff(), withHooks(testHooks{afterLookup: func() {
		if restarted.Swap(true) {
			return
		}
		old := obj.ID()
		srv = restart(t, srv)
		waitFor(t, func() bool { return c.ID() != 0 && obj.ID() != 0 && obj.ID() != old })
	}}))
	owner := dialT(t, srv, quickBackoff())
	var err error
	obj, err = owner.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(context.Context, *Request) error { return nil }}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.Call(ctx, "svc", "m", nil)
	if errors.Is(err, StatusNotFound) {
		t.Fatalf("call of an existing object: %v", err)
	}
	if !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("call across a reconnect: %v, want ErrConnectionLost", err)
	}
	if _, err := c.Call(ctx, "svc", "m", nil); err != nil {
		t.Fatal(err)
	}
}

// An id that a lookup on an earlier session put into the cache is not
// used on a later one.
func TestLookupCacheIsPerSession(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv, quickBackoff())
	owner := dialT(t, srv, quickBackoff())
	if _, err := owner.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(context.Context, *Request) error { return nil }}}); err != nil {
		t.Fatal(err)
	}
	old := c.sessionNow()
	srv = restart(t, srv)
	waitFor(t, func() bool { return c.ID() != 0 && srv.HasPath("svc") })
	// What a lookup that was still running on the old session when the
	// new one was installed records.
	c.cachePut("svc", old, 0x7ffffff0)
	if _, err := c.Call(ctx, "svc", "m", nil); err != nil {
		t.Fatal(err)
	}
	if _, cached := c.cacheGet("svc", c.sessionNow()); !cached {
		t.Fatal("the lookup on the current session was not cached")
	}
}

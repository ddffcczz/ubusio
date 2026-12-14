package ubusio

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ddffcczz/ubusio/internal/fakeubusd"
)

func fastRestore(attempts int) Option {
	return WithRestoreRetry(attempts, func(int) time.Duration { return 20 * time.Millisecond })
}

// restartWithSquatter restarts ubusd and lets another client publish
// path before c reconnects.
func restartWithSquatter(t *testing.T, srv *fakeubusd.Server, path string) (*fakeubusd.Server, *Conn) {
	t.Helper()
	p := srv.Path()
	srv.Close()
	n, err := fakeubusd.Listen(p)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Close)
	squatter := dialT(t, n)
	if _, err := squatter.AddObject(ctxT(t), path, nil); err != nil {
		t.Fatal(err)
	}
	return n, squatter
}

func TestPartialRestoreRetried(t *testing.T) {
	srv := startServer(t)
	reconnected := make(chan error, 2)
	c := dialT(t, srv,
		WithReconnect(func(int) time.Duration { return 100 * time.Millisecond }),
		fastRestore(50),
		OnReconnect(func(_ *Conn, err error) { reconnected <- err }))
	ctx := ctxT(t)
	obj, err := c.AddObject(ctx, "contested", []Method{{Name: "m", Handler: func(context.Context, *Request) error { return nil }}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Listen(ctx, func(Event) {}, "ok"); err != nil {
		t.Fatal(err)
	}

	srv, squatter := restartWithSquatter(t, srv, "contested")
	err = <-reconnected
	if !errors.Is(err, StatusInvalidArgument) {
		t.Fatalf("restore error: %v", err)
	}
	st := c.RestoreStatus()
	if len(st) != 1 || st[0].Kind != "object" || st[0].Name != "contested" || st[0].GaveUp {
		t.Fatalf("status %+v", st)
	}
	// The listener was restored; the object is not usable yet.
	if err := obj.Notify(ctx, "x", nil); !errors.Is(err, ErrNotRegistered) {
		t.Fatalf("notify on unrestored object: %v", err)
	}

	// The path becomes free: the retry restores the object.
	squatter.Close()
	waitFor(t, func() bool { return len(c.RestoreStatus()) == 0 })
	if obj.ID() == 0 || !srv.HasPath("contested") {
		t.Fatal("object not restored")
	}
	caller := dialT(t, srv)
	if _, err := caller.Call(ctx, "contested", "m", nil); err != nil {
		t.Fatal(err)
	}
}

func TestPartialRestoreGivesUp(t *testing.T) {
	srv := startServer(t)
	reconnected := make(chan error, 2)
	c := dialT(t, srv, fastBackoff(), fastRestore(2),
		OnReconnect(func(_ *Conn, err error) { reconnected <- err }))
	ctx := ctxT(t)
	if _, err := c.AddObject(ctx, "contested", nil); err != nil {
		t.Fatal(err)
	}
	restartWithSquatter(t, srv, "contested")
	<-reconnected
	waitFor(t, func() bool {
		st := c.RestoreStatus()
		return len(st) == 1 && st[0].GaveUp
	})
	if st := c.RestoreStatus(); st[0].Attempts != 3 {
		t.Fatalf("attempts %d, want 1 + 2 retries", st[0].Attempts)
	}
}

func TestClosedRegistrationNotRetried(t *testing.T) {
	srv := startServer(t)
	reconnected := make(chan error, 2)
	c := dialT(t, srv, fastBackoff(), fastRestore(50),
		OnReconnect(func(_ *Conn, err error) { reconnected <- err }))
	ctx := ctxT(t)
	obj, err := c.AddObject(ctx, "contested", nil)
	if err != nil {
		t.Fatal(err)
	}
	srv, squatter := restartWithSquatter(t, srv, "contested")
	<-reconnected
	obj.Close()
	squatter.Close()
	time.Sleep(200 * time.Millisecond)
	if srv.HasPath("contested") {
		t.Fatal("closed object restored")
	}
	waitFor(t, func() bool { return len(c.RestoreStatus()) == 0 })
}

func TestPermanentErrors(t *testing.T) {
	if !permanent(StatusPermissionDenied) || !permanent(opError("x", "", "", ErrInvalidName)) || permanent(StatusTimeout) {
		t.Fatal("classification")
	}
}

// A registration closed by its owner leaves RestoreStatus and is not
// restored later.
func TestClosedRegistrationLeavesRestoreStatus(t *testing.T) {
	srv := startServer(t)
	reconnected := make(chan error, 4)
	c := dialT(t, srv,
		WithReconnect(func(int) time.Duration { return 50 * time.Millisecond }),
		fastRestore(50),
		OnReconnect(func(_ *Conn, err error) { reconnected <- err }))
	ctx := ctxT(t)
	obj, err := c.AddObject(ctx, "contested", nil)
	if err != nil {
		t.Fatal(err)
	}
	mon, err := c.Monitor(ctx, func(MonitorEvent) {})
	if err != nil {
		t.Fatal(err)
	}
	srv, squatter := restartWithSquatter(t, srv, "contested")
	srv.SetNonRoot(true) // the monitor cannot be restored either
	<-reconnected
	waitFor(t, func() bool { return len(c.RestoreStatus()) == 2 })

	obj.Close()
	if st := c.RestoreStatus(); len(st) != 1 || st[0].Kind != "monitor" {
		t.Fatalf("after closing the object: %+v", st)
	}
	mon.Close()
	if st := c.RestoreStatus(); len(st) != 0 {
		t.Fatalf("after closing the monitor: %+v", st)
	}

	// Neither comes back when the obstacles go away or the connection is
	// restored again.
	squatter.Close()
	srv.SetNonRoot(false)
	time.Sleep(300 * time.Millisecond)
	if srv.HasPath("contested") || srv.MonitorCount() != 0 {
		t.Fatal("closed registrations were restored")
	}
	srv = restart(t, srv)
	<-reconnected
	waitFor(t, func() bool { return c.ID() != 0 })
	time.Sleep(200 * time.Millisecond)
	if srv.HasPath("contested") || srv.MonitorCount() != 0 || len(c.RestoreStatus()) != 0 {
		t.Fatal("closed registrations came back after a reconnect")
	}
}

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

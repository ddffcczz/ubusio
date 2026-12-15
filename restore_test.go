package ubusio

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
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
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		reconnected := make(chan error, 2)
		c := dialPipeT(t, n,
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

		srv, squatter := n.restartWithSquatter(t, "contested")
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
		caller := dialPipeT(t, n)
		if _, err := caller.Call(ctx, "contested", "m", nil); err != nil {
			t.Fatal(err)
		}
	})
}

func TestPartialRestoreGivesUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		reconnected := make(chan error, 2)
		c := dialPipeT(t, n, fastBackoff(), fastRestore(2),
			OnReconnect(func(_ *Conn, err error) { reconnected <- err }))
		ctx := ctxT(t)
		if _, err := c.AddObject(ctx, "contested", nil); err != nil {
			t.Fatal(err)
		}
		n.restartWithSquatter(t, "contested")
		<-reconnected
		waitFor(t, func() bool {
			st := c.RestoreStatus()
			return len(st) == 1 && st[0].GaveUp
		})
		if st := c.RestoreStatus(); st[0].Attempts != 3 {
			t.Fatalf("attempts %d, want 1 + 2 retries", st[0].Attempts)
		}
	})
}

func TestClosedRegistrationNotRetried(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		reconnected := make(chan error, 2)
		c := dialPipeT(t, n, fastBackoff(), fastRestore(50),
			OnReconnect(func(_ *Conn, err error) { reconnected <- err }))
		ctx := ctxT(t)
		obj, err := c.AddObject(ctx, "contested", nil)
		if err != nil {
			t.Fatal(err)
		}
		srv, squatter := n.restartWithSquatter(t, "contested")
		<-reconnected
		obj.Close()
		squatter.Close()
		time.Sleep(200 * time.Millisecond)
		if srv.HasPath("contested") {
			t.Fatal("closed object restored")
		}
		waitFor(t, func() bool { return len(c.RestoreStatus()) == 0 })
	})
}

func TestPermanentErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		if !permanent(StatusPermissionDenied) || !permanent(opError("x", "", "", ErrInvalidName)) || permanent(StatusTimeout) {
			t.Fatal("classification")
		}
	})
}

// A registration closed by its owner leaves RestoreStatus and is not
// restored later.
func TestClosedRegistrationLeavesRestoreStatus(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		reconnected := make(chan error, 4)
		c := dialPipeT(t, n,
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
		srv, squatter := n.restartWithSquatter(t, "contested")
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
		srv = n.restart()
		<-reconnected
		waitFor(t, func() bool { return c.ID() != 0 })
		time.Sleep(200 * time.Millisecond)
		if srv.HasPath("contested") || srv.MonitorCount() != 0 || len(c.RestoreStatus()) != 0 {
			t.Fatal("closed registrations came back after a reconnect")
		}
	})
}

// Bug: NotifyWait issued while disconnected captured the object id of the
// old session and sent it on the new one (NOT_FOUND).
func TestNotifyAfterReconnectUsesNewID(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		pub := dialPipeT(t, n, fastBackoff())
		ctx := ctxT(t)
		obj, err := pub.AddObject(ctx, "notifier", nil)
		if err != nil {
			t.Fatal(err)
		}
		oldID := obj.ID()
		n.stopServer()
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

		n.startServer()
		for range 2 {
			r := <-done
			if r.err != nil {
				t.Fatalf("notify after reconnect: %v", r.err)
			}
		}
		if obj.ID() == oldID {
			t.Fatal("id not renewed")
		}
	})
}

// Closing a registration that a restore has already re-created removes it
// from the new daemon, also before the new session is in use.
func TestCloseRestoredBeforeInstall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		ctx := ctxT(t)
		var block atomic.Bool
		reached := make(chan struct{}, 1)
		proceed := make(chan struct{})
		c := dialPipeT(t, n, quickBackoff(), withHooks(testHooks{beforeInstall: func() {
			if block.Swap(false) {
				reached <- struct{}{}
				<-proceed
			}
		}}))
		obj, err := c.AddObject(ctx, "svc", nil)
		if err != nil {
			t.Fatal(err)
		}
		l, err := c.Listen(ctx, func(Event) {}, "a", "b")
		if err != nil {
			t.Fatal(err)
		}
		m, err := c.Monitor(ctx, func(MonitorEvent) {})
		if err != nil {
			t.Fatal(err)
		}
		block.Store(true)
		srv = n.restart()
		await(t, reached, "restore")
		if err := obj.Remove(shortCtx(t, quick)); err != nil {
			t.Fatal(err)
		}
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}
		if srv.HasPath("svc") || srv.PatternCount() != 0 || srv.MonitorCount() != 0 {
			t.Fatalf("left behind: path %v, patterns %d, monitors %d", srv.HasPath("svc"), srv.PatternCount(), srv.MonitorCount())
		}
		close(proceed)
		waitFor(t, func() bool { return c.ID() != 0 })
		if _, err := c.AddObject(ctx, "svc", nil); err != nil {
			t.Fatal(err)
		}
	})
}

// A Close that arrives while the registration is being restored waits for
// that and removes the result; one that gives up does not lose it.
func TestCloseWhileRegistrationRestores(t *testing.T) {
	for _, method := range []string{"register", "add"} {
		t.Run(method, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := newPipeNet(t)
				srv := n.server()
				ctx := ctxT(t)
				c := dialPipeT(t, n, quickBackoff())
				var closeIt func() error
				if method == "register" {
					l, err := c.Listen(ctx, func(Event) {}, "a")
					if err != nil {
						t.Fatal(err)
					}
					closeIt = l.Close
				} else {
					m, err := c.Monitor(ctx, func(MonitorEvent) {})
					if err != nil {
						t.Fatal(err)
					}
					closeIt = m.Close
				}
				srv, admit := n.restartRefusing()
				seen, release := srv.Hold(method)
				admit()
				await(t, seen, "restore")
				res := make(chan error, 1)
				go func() { res <- closeIt() }()
				pending(t, res, "Close")
				release()
				if err := recvErr(t, res, "Close"); err != nil {
					t.Fatal(err)
				}
				waitFor(t, func() bool { return c.ID() != 0 })
				if srv.PatternCount() != 0 || srv.MonitorCount() != 0 {
					t.Fatalf("left behind: patterns %d, monitors %d", srv.PatternCount(), srv.MonitorCount())
				}
			})
		})
	}
}

// An object removed while the repair of a failed restore is adding it
// does not stay published.
func TestRemoveDuringRepair(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		ctx := ctxT(t)
		retry := make(chan struct{})
		asked := make(chan struct{})
		markAsked := sync.OnceFunc(func() { close(asked) })
		c := dialPipeT(t, n, quickBackoff(), WithRestoreRetry(3, func(int) time.Duration {
			markAsked()
			<-retry
			return 0
		}))
		obj, err := c.AddObject(ctx, "svc", nil)
		if err != nil {
			t.Fatal(err)
		}
		srv, squatter := n.restartWithSquatter(t, "svc")
		await(t, asked, "repair")
		squatter.Close()
		waitFor(t, func() bool { return !srv.HasPath("svc") })
		resume := stall(t, srv, c)
		ops := len(srv.OpsLog())
		close(retry)
		time.Sleep(100 * time.Millisecond) // the add is on its way
		res := make(chan error, 1)
		go func() { res <- obj.Remove(ctx) }()
		pending(t, res, "Remove")
		resume()
		if err := recvErr(t, res, "Remove"); err != nil {
			t.Fatal(err)
		}
		if len(srv.OpsLog()) == ops {
			t.Fatal("the repair did not run")
		}
		if srv.HasPath("svc") {
			t.Fatal("removed object is published")
		}
	})
}

// Remove that gives up goes on in the background; a further Remove waits
// for it.
func TestRemoveGivenUpCompletes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		ctx := ctxT(t)
		c := dialPipeT(t, n)
		obj, err := c.AddObject(ctx, "svc", nil)
		if err != nil {
			t.Fatal(err)
		}
		resume := stall(t, srv, c)
		if err := obj.Remove(shortCtx(t, 100*time.Millisecond)); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("first: %v", err)
		}
		res := make(chan error, 1)
		go func() { res <- obj.Remove(ctx) }()
		pending(t, res, "second Remove")
		resume()
		if err := recvErr(t, res, "second Remove"); err != nil {
			t.Fatal(err)
		}
		if srv.HasPath("svc") {
			t.Fatal("still published")
		}
	})
}

// A registration closed while the restore is busy with another one is not
// re-created.
func TestClosedBeforeItsRestore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		ctx := ctxT(t)
		c := dialPipeT(t, n, quickBackoff())
		if _, err := c.Listen(ctx, func(Event) {}, "a"); err != nil {
			t.Fatal(err)
		}
		m, err := c.Monitor(ctx, func(MonitorEvent) {})
		if err != nil {
			t.Fatal(err)
		}
		srv, admit := n.restartRefusing()
		seen, release := srv.Hold("register") // listeners come first
		defer release()
		admit()
		await(t, seen, "restore")
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}
		release()
		waitFor(t, func() bool { return c.ID() != 0 })
		if n := srv.MonitorCount(); n != 0 {
			t.Fatalf("%d monitors", n)
		}
	})
}

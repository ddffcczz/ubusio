//go:build unix

package ubusio

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Closing a registration that a restore has already re-created removes it
// from the new daemon, also before the new session is in use.
func TestCloseRestoredBeforeInstall(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	var block atomic.Bool
	reached := make(chan struct{}, 1)
	proceed := make(chan struct{})
	c := dialT(t, srv, quickBackoff(), withHooks(testHooks{beforeInstall: func() {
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
	srv = restart(t, srv)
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
}

// A Close that arrives while the registration is being restored waits for
// that and removes the result; one that gives up does not lose it.
func TestCloseWhileRegistrationRestores(t *testing.T) {
	for _, method := range []string{"register", "add"} {
		t.Run(method, func(t *testing.T) {
			srv := startServer(t)
			ctx := ctxT(t)
			c := dialT(t, srv, quickBackoff())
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
			srv, admit := restartRefusing(t, srv)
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
	}
}

// An object removed while the repair of a failed restore is adding it
// does not stay published.
func TestRemoveDuringRepair(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	retry := make(chan struct{})
	asked := make(chan struct{})
	markAsked := sync.OnceFunc(func() { close(asked) })
	c := dialT(t, srv, quickBackoff(), WithRestoreRetry(3, func(int) time.Duration {
		markAsked()
		<-retry
		return 0
	}))
	obj, err := c.AddObject(ctx, "svc", nil)
	if err != nil {
		t.Fatal(err)
	}
	srv, squatter := restartWithSquatter(t, srv, "svc")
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
}

// Remove that gives up goes on in the background; a further Remove waits
// for it.
func TestRemoveGivenUpCompletes(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv)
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
}

// A registration closed while the restore is busy with another one is not
// re-created.
func TestClosedBeforeItsRestore(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv, quickBackoff())
	if _, err := c.Listen(ctx, func(Event) {}, "a"); err != nil {
		t.Fatal(err)
	}
	m, err := c.Monitor(ctx, func(MonitorEvent) {})
	if err != nil {
		t.Fatal(err)
	}
	srv, admit := restartRefusing(t, srv)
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
}

//go:build unix

package ubusio

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
	"github.com/ddffcczz/ubusio/internal/fakeubusd"
)

func shortCtx(t testing.TB, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func pending(t testing.TB, ch <-chan error, what string) {
	t.Helper()
	select {
	case err := <-ch:
		t.Fatalf("%s returned early: %v", what, err)
	case <-time.After(150 * time.Millisecond):
	}
}

// restartRefusing restarts ubusd without letting clients back in, so that
// the test can prepare the new daemon first.
func restartRefusing(t *testing.T, srv *fakeubusd.Server) (n *fakeubusd.Server, admit func()) {
	t.Helper()
	n = refusingServer(t, srv)
	return n, func() { n.SetRefuse(false) }
}

// stall stops the daemon from reading c's next messages. The read already
// waiting takes one more message, which a lookup provides.
func stall(t testing.TB, srv *fakeubusd.Server, c *Conn) (resume func()) {
	t.Helper()
	resume = srv.PauseRead()
	t.Cleanup(resume)
	c.Lookup(ctxT(t), "none")
	return resume
}

func quickBackoff() Option {
	return WithReconnect(func(int) time.Duration { return 10 * time.Millisecond })
}

// A peer that keeps invoking an object of a draining connection gets
// refusals but cannot delay Shutdown. The hook keeps the reply queue
// from ever running empty: every reply written brings the next request.
func TestInvokeStreamDoesNotHoldShutdown(t *testing.T) {
	srv := startServer(t)
	var stream atomic.Bool
	var next func()
	c := dialT(t, srv, withHooks(testHooks{beforeReply: func() {
		if stream.Load() {
			next()
		}
	}}))
	obj, started, release := heldObject(t, c, "svc")
	p := newRawPeer(t, srv)
	go func() {
		for range p.msgs {
		}
	}()
	body := rawAttrs(nil).u32(attrObjID, obj.ID()).str(attrMethod, "m").raw(attrData, nil)
	var seq atomic.Uint32
	send := func() { p.send(msgInvoke, uint16(seq.Add(1)), obj.ID(), body) }
	next = func() {
		send()
		s := c.sessionNow()
		for i := 0; i < 1000; i++ {
			s.out.mu.Lock()
			n := s.out.frames
			s.out.mu.Unlock()
			if n > 0 {
				return
			}
			time.Sleep(100 * time.Microsecond)
		}
	}
	send()
	await(t, started, "handler")
	res := shutdownAsync(c, shortCtx(t, 5*time.Second))
	waitFor(t, func() bool { return draining(c) })
	stream.Store(true)
	defer stream.Store(false)
	send() // refused: starts the stream
	time.Sleep(100 * time.Millisecond)
	release()
	if err := recvErr(t, res, "Shutdown"); err != nil {
		t.Fatal(err)
	}
}

// Shutdown waits for the refusals owed when the work is done.
func TestShutdownFlushesOwedReplies(t *testing.T) {
	srv := startServer(t)
	var block atomic.Bool
	writing := make(chan struct{}, 8)
	unblock := make(chan struct{})
	c := dialT(t, srv, withHooks(testHooks{beforeReply: func() {
		if block.Load() {
			writing <- struct{}{}
			<-unblock
		}
	}}))
	obj, started, release := heldObject(t, c, "svc")
	p := newRawPeer(t, srv)
	body := rawAttrs(nil).u32(attrObjID, obj.ID()).str(attrMethod, "m").raw(attrData, nil)
	p.send(msgInvoke, 1, obj.ID(), body)
	await(t, started, "handler")
	res := shutdownAsync(c, ctxT(t))
	waitFor(t, func() bool { return draining(c) })
	block.Store(true)
	p.send(msgInvoke, 2, obj.ID(), body)
	await(t, writing, "refusal")
	release()
	pending(t, res, "Shutdown with a reply unwritten")
	close(unblock)
	if err := recvErr(t, res, "Shutdown"); err != nil {
		t.Fatal(err)
	}
	for {
		if m := p.recv(); m.typ == msgStatus && m.seq == 2 {
			if st := Status(beU32(m.attrs[attrStatus])); st != StatusNotFound {
				t.Fatalf("status %v", st)
			}
			break
		}
	}
}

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
	var once sync.Once
	asked := make(chan struct{})
	c := dialT(t, srv, quickBackoff(), WithRestoreRetry(3, func(int) time.Duration {
		once.Do(func() { close(asked) })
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

// A registration whose caller gave up is undone.
func TestAbandonedRegistrationsUndone(t *testing.T) {
	t.Run("object", func(t *testing.T) {
		srv := startServer(t)
		c := dialT(t, srv)
		resume := stall(t, srv, c)
		_, err := c.AddObject(shortCtx(t, 100*time.Millisecond), "svc", nil)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		resume()
		waitFor(t, func() bool {
			_, err := c.AddObject(ctxT(t), "svc", nil)
			return err == nil
		})
	})
	t.Run("listener", func(t *testing.T) {
		srv := startServer(t)
		c := dialT(t, srv)
		seen, release := srv.Hold("register")
		defer release()
		_, err := c.Listen(shortCtx(t, 100*time.Millisecond), func(Event) {}, "a", "b")
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		await(t, seen, "register")
		release()
		waitFor(t, func() bool {
			c.reg.mu.Lock()
			defer c.reg.mu.Unlock()
			return len(c.reg.byID) == 0 && len(c.reg.listeners) == 0 && srv.PatternCount() == 0
		})
	})
}

// A new monitor waits for the removal of the closed one, which therefore
// cannot take the new one away.
func TestMonitorAfterCloseInProgress(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv)
	m1, err := c.Monitor(ctx, func(MonitorEvent) {})
	if err != nil {
		t.Fatal(err)
	}
	seen, release := srv.Hold("remove")
	defer release()
	closed := make(chan error, 1)
	go func() { closed <- m1.Close() }()
	await(t, seen, "remove")
	added := make(chan error, 1)
	go func() { _, err := c.Monitor(ctx, func(MonitorEvent) {}); added <- err }()
	pending(t, added, "Monitor")
	release()
	if err := recvErr(t, closed, "Close"); err != nil {
		t.Fatal(err)
	}
	if err := recvErr(t, added, "Monitor"); err != nil {
		t.Fatal(err)
	}
	if n := srv.MonitorCount(); n != 1 {
		t.Fatalf("%d monitors", n)
	}
	for i := 0; i < 200; i++ {
		c2 := dialT(t, srv)
		a, err := c2.Monitor(ctx, func(MonitorEvent) {})
		if err != nil {
			t.Fatal(err)
		}
		first := make(chan struct{})
		go func() { a.Close(); close(first) }()
		for {
			_, err = c2.Monitor(ctx, func(MonitorEvent) {})
			if !errors.Is(err, ErrMonitorActive) {
				break
			}
		}
		if err != nil {
			t.Fatal(err)
		}
		await(t, first, "Close")
		if n := srv.MonitorCount(); n != 2 {
			t.Fatalf("round %d: %d monitors", i, n)
		}
		c2.Close()
		waitFor(t, func() bool { return srv.MonitorCount() == 1 })
	}
}

func TestMonitorRefusalKeepsMessageLimit(t *testing.T) {
	srv := startServer(t)
	srv.SetNonRoot(true)
	c := dialT(t, srv)
	if _, err := c.Monitor(ctxT(t), func(MonitorEvent) {}); !errors.Is(err, StatusPermissionDenied) {
		t.Fatal(err)
	}
	if c.sessionNow().bigMonitor.Load() {
		t.Fatal("large reports still accepted")
	}
}

// Shutdown during the restore of a monitor does not wait for the daemon
// to answer a compensating removal.
func TestShutdownDuringMonitorRestore(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv, quickBackoff())
	if _, err := c.Monitor(ctxT(t), func(MonitorEvent) {}); err != nil {
		t.Fatal(err)
	}
	srv, admit := restartRefusing(t, srv)
	seen, release := srv.Hold("add")
	defer release()
	_, release2 := srv.Hold("remove")
	defer release2()
	admit()
	await(t, seen, "restore")
	start := time.Now()
	if err := recvErr(t, shutdownAsync(c, ctxT(t)), "Shutdown"); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d > compensateTimeout/2 {
		t.Fatalf("Shutdown took %v", d)
	}
}

// Calls and notifications queued when their session ends never start.
func TestDeadSessionWorkNotRun(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv, quickBackoff(), WithHandlerWorkers(1, 16))
	var runs, notes atomic.Int32
	started := make(chan struct{}, 8)
	unblock := make(chan struct{})
	obj, err := c.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(context.Context, *Request) error {
		runs.Add(1)
		started <- struct{}{}
		<-unblock
		return nil
	}}})
	if err != nil {
		t.Fatal(err)
	}
	pub := dialT(t, srv)
	po, err := pub.AddObject(ctx, "pub", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Subscribe(ctx, "pub", func(context.Context, *Request) error { notes.Add(1); return nil }); err != nil {
		t.Fatal(err)
	}
	waitFor(t, po.HasSubscribers)
	p := newRawPeer(t, srv)
	body := rawAttrs(nil).u32(attrObjID, obj.ID()).str(attrMethod, "m").raw(attrData, nil)
	p.send(msgInvoke, 1, obj.ID(), body)
	await(t, started, "handler")
	p.send(msgInvoke, 2, obj.ID(), body)
	p.send(msgInvoke, 3, obj.ID(), body)
	if err := po.Notify(ctx, "n", nil); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return c.Stats().BufferedBytes >= 3*msgOverhead })
	old := c.sessionNow()
	srv.DropClients()
	waitFor(t, func() bool { return old != c.sessionNow() && c.ID() != 0 })
	// Released at once, while the worker is still busy: only the running
	// call holds budget and nothing waits in the queue.
	waitFor(t, func() bool {
		obj.pmu.Lock()
		defer obj.pmu.Unlock()
		// The one job left drains the subscriber's emptied queue.
		return len(obj.pending) == 0 && len(c.worker.jobs) == 1 && c.Stats().BufferedBytes <= msgOverhead
	})
	close(unblock)
	waitFor(t, func() bool { return c.worker.work.idle() && c.Stats().BufferedBytes == 0 })
	if d := c.Stats(); d.DroppedNotifications != 1 || d.DroppedReplies != 3 { // 2 discarded, 1 of the running call
		t.Fatalf("lost work not counted: %+v", d)
	}
	if runs.Load() != 1 || notes.Load() != 0 {
		t.Fatalf("started on a dead session: %d calls, %d notifications", runs.Load()-1, notes.Load())
	}
}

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

// A call picked by a worker but not started is refused before the object
// is removed, so its caller hears of it.
func TestRemoveRefusesPickedCall(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	var obj atomic.Pointer[Object]
	c := dialT(t, srv, withHooks(testHooks{afterTake: func() {
		if o := obj.Load(); o != nil {
			o.Remove(ctx)
		}
	}}))
	var runs atomic.Int32
	o, err := c.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(context.Context, *Request) error { runs.Add(1); return nil }}})
	if err != nil {
		t.Fatal(err)
	}
	obj.Store(o)
	caller := dialT(t, srv)
	if _, err := caller.Call(shortCtx(t, quick), "svc", "m", nil); !errors.Is(err, StatusNotFound) {
		t.Fatal(err)
	}
	if runs.Load() != 0 {
		t.Fatal("handler ran")
	}
}

// Backoff functions are user code: closing from them must not deadlock.
func TestCloseFromBackoff(t *testing.T) {
	for _, which := range []string{"reconnect", "restore"} {
		t.Run(which, func(t *testing.T) {
			srv := startServer(t)
			var conn atomic.Pointer[Conn]
			res := make(chan error, 1)
			closeIt := func(int) time.Duration {
				if c := conn.Swap(nil); c != nil {
					res <- c.Close()
				}
				return time.Millisecond
			}
			opts := []Option{WithReconnect(closeIt)}
			if which == "restore" {
				opts = []Option{quickBackoff(), WithRestoreRetry(3, closeIt)}
			}
			c := dialT(t, srv, opts...)
			if _, err := c.AddObject(ctxT(t), "svc", nil); err != nil {
				t.Fatal(err)
			}
			conn.Store(c)
			if which == "restore" {
				restartWithSquatter(t, srv, "svc")
			} else {
				srv.DropClients()
			}
			if err := recvErr(t, res, "Close"); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// Descriptors of calls discarded by Remove are closed.
func TestRemoveClosesQueuedDescriptor(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv, WithHandlerWorkers(1, 16))
	_, started, release := heldObject(t, c, "busy")
	o, err := c.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(context.Context, *Request) error { return nil }}})
	if err != nil {
		t.Fatal(err)
	}
	caller := dialT(t, srv)
	go caller.Call(ctx, "busy", "m", nil)
	await(t, started, "handler")
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	res := make(chan error, 1)
	go func() { _, _, err := caller.CallFD(ctx, "svc", "m", blobmsg.Table{}, w); res <- err }()
	waitFor(t, func() bool { o.pmu.Lock(); defer o.pmu.Unlock(); return len(o.pending) == 1 })
	if err := o.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if err := recvErr(t, res, "call"); !errors.Is(err, StatusNotFound) {
		t.Fatal(err)
	}
	w.Close()
	r.SetReadDeadline(time.Now().Add(quick))
	if _, err := r.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("a copy of the descriptor is still open: %v", err)
	}
	release()
}

// A done context interrupts a write the daemon does not read.
func TestContextInterruptsWrite(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv, WithWriteTimeout(0))
	resume := srv.PauseRead()
	defer resume()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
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

// What the reader of another session reports does not touch the current
// one.
func TestOtherSessionsIgnored(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv)
	o, err := c.AddObject(ctxT(t), "svc", nil)
	if err != nil {
		t.Fatal(err)
	}
	other := newSession(c, nil)
	c.lost(other, ErrConnectionLost)
	if c.ID() == 0 {
		t.Fatal("the end of another session took the link down")
	}
	if c.reg.lookup(other, o.ID()) != nil {
		t.Fatal("a request of another session was routed")
	}
}

// Every change of the monitor slot waits for the monitor operation lock.
func TestMonitorChangesSerialised(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv)
	if err := c.monOp.Lock(ctxT(t)); err != nil {
		t.Fatal(err)
	}
	res := make(chan error, 1)
	go func() { _, err := c.Monitor(ctxT(t), func(MonitorEvent) {}); res <- err }()
	pending(t, res, "Monitor")
	if n := srv.MonitorCount(); n != 0 {
		t.Fatalf("%d monitors", n)
	}
	c.monOp.Unlock()
	if err := recvErr(t, res, "Monitor"); err != nil {
		t.Fatal(err)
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

// A call of an object already withdrawn is not started, also if Remove
// has not got to discarding it yet.
func TestNoStartAfterWithdrawal(t *testing.T) {
	o := &Object{}
	q := &queuedCall{}
	o.accept(q)
	o.removed.Store(true)
	if o.start(q) {
		t.Fatal("started")
	}
}

// Close fails registrations in flight like any pending request.
func TestCloseFailsRegistrationInFlight(t *testing.T) {
	for name, register := range map[string]func(context.Context, *Conn) error{
		"object":   func(ctx context.Context, c *Conn) error { _, err := c.AddObject(ctx, "svc", nil); return err },
		"listener": func(ctx context.Context, c *Conn) error { _, err := c.Listen(ctx, func(Event) {}, "x"); return err },
		"subscriber": func(ctx context.Context, c *Conn) error {
			_, err := c.NewSubscriber(ctx, func(context.Context, *Request) error { return nil })
			return err
		},
		"monitor": func(ctx context.Context, c *Conn) error { _, err := c.Monitor(ctx, func(MonitorEvent) {}); return err },
	} {
		t.Run(name, func(t *testing.T) {
			srv := startServer(t)
			c := dialT(t, srv)
			stall(t, srv, c)
			res := make(chan error, 1)
			go func() { res <- register(context.Background(), c) }()
			pending(t, res, "registration")
			c.Close()
			if err := recvErr(t, res, "registration"); !errors.Is(err, ErrClosed) {
				t.Fatal(err)
			}
		})
	}
}

// The default request timeout bounds a registration as a whole. With a
// longer deadline of the caller each of its requests has the time up to
// that deadline, and disabling the timeout disables it.
func TestRegistrationTimeoutWholeCall(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv, WithRequestTimeout(400*time.Millisecond))
	// Four requests answered after 150 ms each: more than the timeout
	// together, less than it one by one.
	listen := func(ctx context.Context) error {
		res := make(chan error, 1)
		seen, release := srv.Hold("register")
		go func() { _, err := c.Listen(ctx, func(Event) {}, "a", "b", "c", "d"); res <- err }()
		for i := 0; ; i++ {
			select {
			case err := <-res:
				release()
				return err
			case <-seen:
			}
			time.Sleep(150 * time.Millisecond)
			old := release
			if i < 3 {
				seen, release = srv.Hold("register")
			} else {
				seen = nil
			}
			old()
		}
	}
	if err := listen(ctxT(t)); err != nil {
		t.Fatal(err)
	}
	patterns := srv.PatternCount()
	start := time.Now()
	if err := listen(context.Background()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if d := time.Since(start); d < 400*time.Millisecond || d > 600*time.Millisecond+quick {
		t.Fatalf("after %v", d)
	}
	waitFor(t, func() bool { return srv.PatternCount() <= patterns })
	unbounded := dialT(t, srv, WithRequestTimeout(0))
	octx, cancel := unbounded.opContext(context.Background())
	defer cancel()
	if d, ok := octx.Deadline(); ok {
		t.Fatalf("deadline %v", d)
	}
}

// An object whose reply arrives after the request timeout does not stay
// published.
func TestLateAddObjectReply(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv, WithRequestTimeout(200*time.Millisecond))
	resume := stall(t, srv, c)
	if _, err := c.AddObject(context.Background(), "svc", nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	resume()
	waitFor(t, func() bool {
		_, err := c.AddObject(ctxT(t), "svc", nil)
		return err == nil
	})
}

// An object whose id arrived but whose status never did is removed.
func TestAddObjectWithoutStatus(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv, WithRequestTimeout(200*time.Millisecond))
	_, release := srv.Hold("add_object")
	defer release()
	if _, err := c.AddObject(context.Background(), "svc", nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return !srv.HasPath("svc") })
}

// A listener whose registration times out half way leaves nothing behind,
// whether the request timeout or the caller's deadline ran out.
func TestListenTimeoutCleansUp(t *testing.T) {
	for name, ctx := range map[string]func() context.Context{
		"request timeout": context.Background,
		"caller deadline": func() context.Context { return shortCtx(t, 300*time.Millisecond) },
	} {
		t.Run(name, func(t *testing.T) {
			srv := startServer(t)
			c := dialT(t, srv, WithRequestTimeout(200*time.Millisecond))
			_, release := srv.Hold("register")
			defer release()
			if _, err := c.Listen(ctx(), func(Event) {}, "a"); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal(err)
			}
			waitFor(t, func() bool { return srv.PatternCount() == 0 })
		})
	}
}

// A monitor or listener in flight when Shutdown starts completes and is
// then removed at ubusd while the drain goes on.
func TestRegistrationInFlightIsQuiesced(t *testing.T) {
	for _, method := range []string{"add", "register"} {
		t.Run(method, func(t *testing.T) {
			srv := startServer(t)
			ctx := ctxT(t)
			c := dialT(t, srv)
			caller := dialT(t, srv)
			_, held, release := heldObject(t, c, "svc")
			go caller.Call(ctx, "svc", "m", nil)
			await(t, held, "handler")
			seen, answer := srv.Hold(method)
			defer answer()
			res := make(chan error, 1)
			go func() {
				var err error
				if method == "add" {
					_, err = c.Monitor(ctx, func(MonitorEvent) {})
				} else {
					_, err = c.Listen(ctx, func(Event) {}, "x")
				}
				res <- err
			}()
			await(t, seen, "registration")
			sres := shutdownAsync(c, ctx)
			waitFor(t, func() bool { return draining(c) })
			time.Sleep(100 * time.Millisecond) // unregisterAll has run
			answer()
			if err := recvErr(t, res, "registration"); err != nil {
				t.Fatal(err)
			}
			if srv.MonitorCount() != 0 || srv.PatternCount() != 0 {
				t.Fatalf("still registered: monitors %d, patterns %d", srv.MonitorCount(), srv.PatternCount())
			}
			release()
			if err := recvErr(t, sres, "Shutdown"); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A removal that failed is tried again by the next Close.
func TestFailedRemovalRetried(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv, WithRequestTimeout(200*time.Millisecond))
	count := func(suffix, prefix string) (n int) {
		for _, op := range srv.OpsLog() {
			if strings.HasPrefix(op, prefix) && strings.HasSuffix(op, suffix) {
				n++
			}
		}
		return n
	}
	m, err := c.Monitor(ctx, func(MonitorEvent) {})
	if err != nil {
		t.Fatal(err)
	}
	_, release := srv.Hold("remove")
	if err := m.Close(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first: %v", err)
	}
	time.Sleep(100 * time.Millisecond) // the removal itself has failed
	release()
	if err := m.Close(); err != nil {
		t.Fatalf("second: %v", err)
	}
	if n := count(" remove", ""); n != 2 {
		t.Fatalf("%d monitor removals", n)
	}
	o, err := c.AddObject(ctx, "svc", nil)
	if err != nil {
		t.Fatal(err)
	}
	removals := fmt.Sprintf("%d ", msgRemoveObject)
	before := count("", removals)
	resume := stall(t, srv, c)
	if err := o.Close(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("first: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	resume()
	if err := o.Close(); err != nil {
		t.Fatalf("second: %v", err)
	}
	if n := count("", removals) - before; n != 2 {
		t.Fatalf("%d object removals", n)
	}
}

// Whichever comes first, the object id or the caller giving up, exactly
// one of the two sides gets to remove the object, once.
func TestIDClaim(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv)
	s := c.sessionNow()
	removals := func() (n int) {
		for _, op := range srv.OpsLog() {
			if strings.HasPrefix(op, "7 ") {
				n++
			}
		}
		return n
	}

	k := newIDClaim(1)
	c.objectIDArrived(s, k, 100)
	c.objectIDArrived(s, k, 101)
	if id, ok := k.seen(); !ok || id != 100 {
		t.Fatal(id, ok)
	}
	if id, ok := k.abandon(); !ok || id != 100 {
		t.Fatal(id, ok)
	}
	c.objectIDArrived(s, k, 102)
	if _, ok := k.abandon(); ok {
		t.Fatal("given up twice")
	}

	k = newIDClaim(1)
	if _, ok := k.abandon(); ok {
		t.Fatal("no id arrived")
	}
	for i := 0; i < 100; i++ {
		c.objectIDArrived(s, k, 200)
	}
	waitFor(t, func() bool { return removals() > 0 })
	time.Sleep(50 * time.Millisecond)
	if n := removals(); n != 1 {
		t.Fatalf("%d removals", n)
	}
}

// A refused add_object leaves no route to the id that came before the
// refusal.
func TestRefusedAddObjectUnbound(t *testing.T) {
	path := evilServer(t, func(nc *net.UnixConn) {
		var hb [frameHeaderLen]byte
		h, _, err := readFrame(nc, hb[:], 1<<20)
		if err != nil {
			return
		}
		nc.Write(frameOf(msgData, h.seq, h.peer, func(m *msgBuilder) { m.u32(attrObjID, 777) }))
		nc.Write(frameOf(msgStatus, h.seq, h.peer, func(m *msgBuilder) { m.u32(attrStatus, uint32(StatusInvalidArgument)) }))
		readFrame(nc, hb[:], 1<<20) // until the client leaves
	})
	c, err := Dial(ctxT(t), WithSocketPath(path))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.AddObject(ctxT(t), "svc", nil); !errors.Is(err, StatusInvalidArgument) {
		t.Fatal(err)
	}
	c.reg.mu.Lock()
	defer c.reg.mu.Unlock()
	if r, ok := c.reg.byID[777]; ok {
		t.Fatalf("still routed to %T", r)
	}
}

// Only the peer a request was sent to can answer it late.
func TestLateReplyFromOtherPeerIgnored(t *testing.T) {
	c := dialT(t, startServer(t))
	s := c.sessionNow()
	var seen atomic.Int32
	r, err := s.newRequest(peerIs(0), func(*session, *message) { seen.Add(1) }, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	s.removeRequest(r, false)
	s.deliver(&message{header: header{typ: msgData, seq: r.seq, peer: 5}}, nil)
	if seen.Load() != 0 {
		t.Fatal("answer of another peer accepted")
	}
	s.deliver(&message{header: header{typ: msgData, seq: r.seq}}, nil)
	if seen.Load() != 1 {
		t.Fatal("late answer ignored")
	}
}

// A reply refused by the memory budget does not keep its descriptor.
func TestRefusedReplyClosesDescriptor(t *testing.T) {
	c := dialT(t, startServer(t))
	r, err := c.sessionNow().newRequest(peerIs(0), nil, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	n := c.budget.limit - c.Stats().BufferedBytes
	if !c.reserve(int(n)) {
		t.Fatal("cannot fill the budget")
	}
	defer c.budget.give(int(n))
	pr, pw := pipeT(t)
	defer pw.Close()
	r.push(&message{fd: pr})
	if err := pr.Close(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("descriptor left open (%v)", err)
	}
}

// Repeated late replies to an abandoned add_object remove one object, and
// a descriptor that comes with one is closed.
func TestLateAddObjectFlood(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv, WithRequestTimeout(200*time.Millisecond))
	resume := stall(t, srv, c)
	defer resume()
	if _, err := c.AddObject(context.Background(), "svc", nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	s := c.sessionNow()
	var seq uint16
	s.mu.Lock()
	for n, st := range s.stale {
		if st.onReader != nil {
			seq = n
		}
	}
	s.mu.Unlock()
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer pw.Close()
	before := runtime.NumGoroutine()
	for i := 0; i < 10000; i++ {
		m := &message{header: header{typ: msgData, seq: seq}}
		m.attrs.has[attrObjID], m.attrs.objID = true, 999999
		if i == 0 {
			m.fd = pr
		}
		s.deliver(m, nil)
	}
	if n := runtime.NumGoroutine(); n > before+5 {
		t.Fatalf("%d goroutines started", n-before)
	}
	if err := pr.Close(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("late descriptor left open (%v)", err)
	}
}

// Registrations given up while their replies arrive, with other goroutines
// inspecting the connection: nothing deadlocks and no object stays behind.
func TestAbandonedAddObjectRace(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv)
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	var paths []string
	for g := 0; g < 4; g++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					c.ID()
				}
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				path := fmt.Sprintf("o%d.%d", g, i)
				// The request itself times out, not just the wait.
				actx, cancel := context.WithTimeout(context.Background(), time.Duration(5+i%200)*time.Microsecond)
				s := c.sessionNow()
				_, err := c.addObject(actx, s, path, nil, false, nil)
				cancel()
				if err != nil {
					mu.Lock()
					paths = append(paths, path)
					mu.Unlock()
				}
			}
		}()
	}
	time.Sleep(2 * time.Second)
	close(stop)
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		panic("deadlock")
	}
	waitFor(t, func() bool {
		for _, p := range paths {
			if srv.HasPath(p) {
				return false
			}
		}
		return true
	})
}

// Close does not return while the library's own goroutines are running.
func TestCloseWaitsForLibraryGoroutines(t *testing.T) {
	c := dialT(t, startServer(t))
	block := make(chan struct{})
	c.spawn(func() { <-block })
	res := make(chan error, 1)
	go func() { res <- c.Close() }()
	pending(t, res, "Close")
	close(block)
	recvErr(t, res, "Close")
}

// Shutdown does not touch a registration somebody else is changing.
func TestShutdownWaitsForListenerOperation(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv)
	l, err := c.Listen(ctx, func(Event) {}, "a")
	if err != nil {
		t.Fatal(err)
	}
	if err := l.op.Lock(ctx); err != nil {
		t.Fatal(err)
	}
	res := make(chan error, 1)
	go func() { res <- c.Shutdown(ctx) }()
	pending(t, res, "Shutdown")
	if n := srv.PatternCount(); n != 1 {
		t.Errorf("%d patterns while the operation lock is held", n)
	}
	l.op.Unlock()
	if err := recvErr(t, res, "Shutdown"); err != nil {
		t.Fatal(err)
	}
}

// Work that appears while Shutdown flushes the last replies is waited for.
func TestDrainRechecksAfterFlush(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	var armed atomic.Bool
	atReply, goOn := make(chan struct{}, 1), make(chan struct{})
	c := dialT(t, srv, withHooks(testHooks{beforeReply: func() {
		if armed.Load() {
			select {
			case atReply <- struct{}{}:
			default:
			}
			<-goOn
		}
	}}))
	caller := dialT(t, srv)
	_, held, release := heldObject(t, c, "svc")
	go caller.Call(ctx, "svc", "m", nil)
	await(t, held, "handler")
	res := make(chan error, 1)
	go func() { res <- c.Shutdown(ctx) }()
	waitFor(t, c.draining)
	armed.Store(true)
	go caller.Call(ctx, "svc", "m", nil) // refused: queues a reply
	await(t, atReply, "reply writer")
	release()
	pending(t, res, "Shutdown") // flushing
	c.worker.work.add()
	close(goOn)
	pending(t, res, "Shutdown")
	c.worker.work.done()
	if err := recvErr(t, res, "Shutdown"); err != nil {
		t.Fatal(err)
	}
}

// A caller's deadline does not cut a removal short, with or without a
// request timeout.
func TestCallerDeadlineDoesNotBoundRemoval(t *testing.T) {
	for _, timeout := range []time.Duration{0, 5 * time.Second} {
		srv := startServer(t)
		ctx := ctxT(t)
		c := dialT(t, srv, WithRequestTimeout(timeout))
		obj, err := c.AddObject(ctx, "svc", nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := obj.op.Lock(ctx); err != nil { // a restore is busy with it
			t.Fatal(err)
		}
		if err := obj.Remove(shortCtx(t, 50*time.Millisecond)); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
		obj.op.Unlock()
		waitFor(t, func() bool { return !srv.HasPath("svc") })
	}
}

// A creation counts as work from start to end, so that Shutdown cannot
// close the connection between two of its requests.
func TestRegistrationIsOutstandingWork(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv)
	if err := c.monOp.Lock(ctxT(t)); err != nil { // no request is in flight
		t.Fatal(err)
	}
	res := make(chan error, 1)
	go func() { _, err := c.Monitor(ctxT(t), func(MonitorEvent) {}); res <- err }()
	pending(t, res, "Monitor")
	idle := c.worker.work.idle()
	c.monOp.Unlock()
	if err := recvErr(t, res, "Monitor"); err != nil {
		t.Fatal(err)
	}
	if idle {
		t.Fatal("a registration under way is not counted")
	}
}

// A caller with a distant deadline that gives up does not keep the
// registration going longer than the request timeout.
func TestAbandonedRegistrationEnds(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv, WithRequestTimeout(200*time.Millisecond))
	seen, release := srv.Hold("register")
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	res := make(chan error, 1)
	go func() { _, err := c.Listen(ctx, func(Event) {}, "a"); res <- err }()
	await(t, seen, "register")
	cancel()
	if err := recvErr(t, res, "Listen"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := c.regSem.Lock(shortCtx(t, quick)); err != nil {
		t.Fatal("the registration goes on")
	}
	c.regSem.Unlock()
}

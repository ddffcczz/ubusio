package ubusio

import (
	"context"
	"errors"
	"path"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// libraryGoroutines returns the stacks of goroutines that run code of
// this package (not its tests, not the stand-in daemon).
func libraryGoroutines() []string {
	buf := make([]byte, 1<<20)
	buf = buf[:runtime.Stack(buf, true)]
	// The directory of this package as stacks print it, whatever the
	// checkout is called (also a module cache path or a -trimpath build).
	_, self, _, _ := runtime.Caller(0)
	re := regexp.MustCompile(`(?m)^\s+` + regexp.QuoteMeta(path.Dir(self)) + `/([a-z_0-9]+)\.go:\d+`)
	var out []string
	for g := range strings.SplitSeq(string(buf), "\n\n") {
		if strings.Contains(g, "runtime.Stack") {
			continue
		}
		for _, m := range re.FindAllStringSubmatch(g, -1) {
			if !strings.HasSuffix(m[1], "_test") {
				out = append(out, g)
				break
			}
		}
	}
	return out
}

// expectNoLeakedGoroutines fails if goroutines of the library are still
// alive shortly after the connections were closed.
func expectNoLeakedGoroutines(t testing.TB) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		g := libraryGoroutines()
		if len(g) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d library goroutines leaked, first:\n%s", len(g), g[0])
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func within(t *testing.T, d time.Duration, what string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() { fn(); close(done) }()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("%s did not return within %v", what, d)
	}
}

// Close never waits for user handlers, so it can be called from inside
// any kind of handler.
func TestCloseFromHandlers(t *testing.T) {
	for _, kind := range []string{"method", "listener", "subscriber", "monitor", "onsubscribers", "ontargetremoved"} {
		t.Run(kind, func(t *testing.T) {
			srv := startServer(t)
			ctx := ctxT(t)
			c := dialT(t, srv)
			other := dialT(t, srv)
			closed := make(chan struct{}, 1)
			fire := func() {
				c.Close()
				c.Close()
				c.Shutdown(context.Background()) // nil after Close
				select {
				case closed <- struct{}{}:
				default:
				}
			}
			switch kind {
			case "method":
				c.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(context.Context, *Request) error { fire(); return nil }}})
				go other.Call(ctx, "svc", "m", nil)
			case "listener":
				c.Listen(ctx, func(Event) { fire() }, "ev.*")
				other.Send(ctx, "ev.x", nil)
			case "subscriber":
				obj, _ := other.AddObject(ctx, "pub", nil)
				c.Subscribe(ctx, "pub", func(context.Context, *Request) error { fire(); return nil })
				waitFor(t, obj.HasSubscribers)
				obj.Notify(ctx, "n", nil)
			case "monitor":
				c.Monitor(ctx, func(MonitorEvent) { fire() })
				other.Send(ctx, "ev.x", nil)
			case "onsubscribers":
				c.AddObject(ctx, "svc2", nil, OnSubscribers(func(bool) { fire() }))
				other.Subscribe(ctx, "svc2", func(context.Context, *Request) error { return nil })
			case "ontargetremoved":
				obj, _ := other.AddObject(ctx, "gone", nil)
				sub, err := c.NewSubscriber(ctx, func(context.Context, *Request) error { return nil },
					OnTargetRemoved(func(uint32, string) { fire() }))
				if err != nil {
					t.Fatal(err)
				}
				if err := sub.Subscribe(ctx, "gone"); err != nil {
					t.Fatal(err)
				}
				obj.Close()
			}
			select {
			case <-closed:
			case <-time.After(5 * time.Second):
				t.Fatal("handler did not run or Close deadlocked")
			}
			other.Close()
			expectNoLeakedGoroutines(t)
		})
	}
}

// Many concurrent Close and Shutdown calls: no panic (double close), no
// deadlock, one consistent outcome.
func TestCloseShutdownConcurrent(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv, WithReconnect(ExponentialBackoff(5*time.Millisecond, 20*time.Millisecond)))
	c.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(context.Context, *Request) error { return nil }}})
	c.Listen(ctx, func(Event) {}, "ev.*")
	var wg sync.WaitGroup
	errs := make(chan error, 40)
	for range 20 {
		wg.Add(2)
		go func() { defer wg.Done(); c.Close() }()
		go func() {
			defer wg.Done()
			sctx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			errs <- c.Shutdown(sctx)
		}()
	}
	within(t, 10*time.Second, "concurrent Close/Shutdown", wg.Wait)
	close(errs)
	for err := range errs {
		if err != nil && !errors.Is(err, ErrShutdownAborted) {
			t.Fatalf("Shutdown: %v", err)
		}
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	expectNoLeakedGoroutines(t)
	if c.budget.used.Load() != 0 {
		t.Fatal("budget not empty")
	}
}

// A handler that never returns: Shutdown times out, closes the
// connection and returns an error that wraps the context error.
func TestShutdownTimeoutForcesClose(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	server := dialT(t, srv)
	other := dialT(t, srv)
	hung := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	server.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(ctx context.Context, r *Request) error {
		close(hung)
		<-release // ignores ctx
		return nil
	}}})
	go other.Call(ctx, "svc", "m", nil)
	<-hung
	sctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := server.Shutdown(sctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("too slow")
	}
	if _, err := server.Lookup(ctx, "svc"); !errors.Is(err, ErrClosed) {
		t.Fatalf("connection not closed: %v", err)
	}
	if err := server.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown after Close: %v", err)
	}
}

// The handler context is cancelled by a forced Shutdown, so a handler
// that honours it ends.
func TestShutdownCancelsHandlerContext(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	server := dialT(t, srv)
	other := dialT(t, srv)
	started := make(chan struct{})
	ended := make(chan struct{})
	server.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(ctx context.Context, r *Request) error {
		close(started)
		<-ctx.Done()
		close(ended)
		return ctx.Err()
	}}})
	go other.Call(ctx, "svc", "m", nil)
	<-started
	sctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	server.Shutdown(sctx)
	select {
	case <-ended:
	case <-time.After(3 * time.Second):
		t.Fatal("handler context was not cancelled")
	}
}

// Graceful: a slow handler that finishes gets to reply before the
// connection closes.
func TestShutdownWaitsForSlowHandler(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	server := dialT(t, srv)
	caller := dialT(t, srv)
	started := make(chan struct{})
	server.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(ctx context.Context, r *Request) error {
		close(started)
		time.Sleep(300 * time.Millisecond)
		return r.Reply(map[string]any{"done": int32(1)})
	}}})
	result := make(chan error, 1)
	go func() {
		t, err := caller.Call(ctx, "svc", "m", nil)
		if err == nil {
			if v, _ := t.Int("done"); v != 1 {
				err = errors.New("no reply data")
			}
		}
		result <- err
	}()
	<-started
	start := time.Now()
	if err := server.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) < 200*time.Millisecond {
		t.Fatal("Shutdown did not wait for the handler")
	}
	if err := <-result; err != nil {
		t.Fatalf("the caller of the slow handler: %v", err)
	}
	// Registrations are refused while shutting down and after.
	if _, err := server.AddObject(ctx, "later", nil); err == nil {
		t.Fatal("AddObject after Shutdown")
	}
	caller.Close()
	expectNoLeakedGoroutines(t)
}

// A deferred request that is completed later is waited for.
func TestShutdownWaitsForDeferredRequest(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	server := dialT(t, srv)
	caller := dialT(t, srv)
	held := make(chan *Request, 1)
	server.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(ctx context.Context, r *Request) error {
		r.Defer()
		held <- r
		return nil
	}}})
	result := make(chan error, 1)
	go func() { _, err := caller.Call(ctx, "svc", "m", nil); result <- err }()
	req := <-held
	go func() { time.Sleep(200 * time.Millisecond); req.Complete(nil) }()
	if err := server.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

// Requests that still reach a draining connection are answered with an
// error status and do not run the handler.
func TestShutdownRefusesNewInvokes(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	server := dialT(t, srv)
	caller := dialT(t, srv)
	var runs atomic.Int32
	server.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(context.Context, *Request) error { runs.Add(1); return nil }}})
	if _, err := caller.Call(ctx, "svc", "m", nil); err != nil {
		t.Fatal(err)
	}
	// The object is still published (nothing was withdrawn yet) but the
	// connection is draining: a request that is already on its way.
	server.worker.work.closeGate()
	_, err := caller.Call(ctx, "svc", "m", nil)
	if !errors.Is(err, StatusNotFound) {
		t.Fatalf("got %v", err)
	}
	if runs.Load() != 1 {
		t.Fatalf("the handler ran %d times", runs.Load())
	}
}

// Shutdown removes listeners and the monitor at ubusd first and refuses
// new calls; objects stay published so that running handlers can reply.
func TestShutdownWithdrawsRegistrations(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	server := dialT(t, srv)
	caller := dialT(t, srv)
	started := make(chan struct{})
	release := make(chan struct{})
	server.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(ctx context.Context, r *Request) error {
		close(started)
		<-release
		return nil
	}}})
	server.Listen(ctx, func(Event) {}, "ev.*")
	server.Monitor(ctx, func(MonitorEvent) {})
	pub, err := caller.AddObject(ctx, "pub", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := server.Subscribe(ctx, "pub", func(context.Context, *Request) error { return nil }); err != nil {
		t.Fatal(err)
	}
	waitFor(t, pub.HasSubscribers)
	go caller.Call(ctx, "svc", "m", nil)
	<-started
	done := make(chan error, 1)
	go func() { done <- server.Shutdown(ctx) }()
	waitFor(t, func() bool { return srv.PatternCount() == 0 && srv.MonitorCount() == 0 && !pub.HasSubscribers() })
	if !srv.HasPath("svc") {
		t.Fatal("object withdrawn while its handler runs")
	}
	if _, err := caller.Call(ctx, "svc", "m", nil); !errors.Is(err, StatusNotFound) {
		t.Fatalf("a new call: %v", err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return !srv.HasPath("svc") })
}

// Shutdown called with a handler's context does not wait for itself.
func TestShutdownFromHandler(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	server := dialT(t, srv)
	caller := dialT(t, srv)
	res := make(chan error, 1)
	server.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(hctx context.Context, r *Request) error {
		res <- server.Shutdown(hctx)
		return nil
	}}})
	go caller.Call(ctx, "svc", "m", nil)
	select {
	case err := <-res:
		if !errors.Is(err, ErrShutdownInHandler) {
			t.Fatalf("got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Shutdown deadlocked in a handler")
	}
	// The connection is draining; Shutdown from outside finishes it.
	if err := server.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}

// Two Shutdown calls share one result.
func TestShutdownConcurrentSameResult(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	server := dialT(t, srv)
	caller := dialT(t, srv)
	started := make(chan struct{})
	server.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(context.Context, *Request) error {
		close(started)
		time.Sleep(200 * time.Millisecond)
		return nil
	}}})
	go caller.Call(ctx, "svc", "m", nil)
	<-started
	errs := make(chan error, 2)
	for range 2 {
		go func() { errs <- server.Shutdown(ctx) }()
	}
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
}

// Close while the connection is being re-established stops it.
func TestCloseDuringReconnect(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv, WithReconnect(ExponentialBackoff(10*time.Millisecond, 50*time.Millisecond)))
	c.AddObject(ctxT(t), "svc", nil)
	srv.Close() // the daemon is gone: the connection keeps trying
	time.Sleep(150 * time.Millisecond)
	within(t, 2*time.Second, "Close during reconnect", func() { c.Close() })
	expectNoLeakedGoroutines(t)
}

// Close while registrations are being restored aborts the restore.
func TestCloseDuringRestore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		reconnected := make(chan struct{}, 1)
		c := dialPipeT(t, n, WithReconnect(ExponentialBackoff(10*time.Millisecond, 50*time.Millisecond)),
			OnReconnect(func(*Conn, error) { reconnected <- struct{}{} }))
		if _, err := c.Monitor(ctxT(t), func(MonitorEvent) {}); err != nil {
			t.Fatal(err)
		}
		n.stopServer()
		synctest.Wait()                                       // the connection waits for its next attempt
		n.startServer().SetMonitorReplyDelay(2 * time.Second) // restoring the monitor takes long
		time.Sleep(300 * time.Millisecond)                    // the restore is under way
		start := time.Now()
		within(t, 3*time.Second, "Close during restore", func() { c.Close() })
		if time.Since(start) > time.Second {
			t.Fatalf("Close waited %v for the restore", time.Since(start))
		}
		expectNoLeakedGoroutines(t)
	})
}

// Object.Close discards calls that have not started and refuses them; no
// handler starts after it returns; it does not wait for the running one.
func TestObjectCloseDiscardsQueuedCalls(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		ctx := ctxT(t)
		server := dialPipeT(t, n, WithHandlerWorkers(1, 16))
		caller := dialPipeT(t, n)
		var runs atomic.Int32
		started := make(chan struct{}, 1)
		release := make(chan struct{})
		obj, err := server.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(context.Context, *Request) error {
			runs.Add(1)
			select {
			case started <- struct{}{}:
			default:
			}
			<-release
			return nil
		}}})
		if err != nil {
			t.Fatal(err)
		}
		id := obj.ID()
		results := make(chan error, 5)
		args := map[string]any{"s": strings.Repeat("x", 10<<10)}
		cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		for range 5 {
			go func() { _, err := caller.CallID(cctx, id, "m", args); results <- err }()
		}
		<-started
		settle()
		within(t, 2*time.Second, "Object.Close", func() { obj.Close() })
		if got := server.Stats().BufferedBytes; got > 15<<10 {
			t.Fatalf("%d bytes still buffered", got)
		}
		// The queued calls are refused while the first one still runs.
		for range 4 {
			if err := <-results; !errors.Is(err, StatusNotFound) {
				t.Fatalf("queued call: %v", err)
			}
		}
		close(release)
		<-results
		time.Sleep(100 * time.Millisecond)
		if n := runs.Load(); n != 1 {
			t.Fatalf("%d invocations", n)
		}
		synctest.Wait()
		if used := server.budget.used.Load(); used != 0 {
			t.Fatalf("%d bytes of the budget still used", used)
		}
	})
}

// A daemon that never answers delays a drain by confirmTimeout at most,
// also without any other deadline; the result is then nil although
// nothing was confirmed. A shorter context of the caller ends the wait.
func TestDrainRoundTripIsBounded(t *testing.T) {
	t.Run("no deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			n := newPipeNet(t)
			srv := n.server()
			c := dialPipeT(t, n, WithRequestTimeout(0))
			_, release := srv.Hold("ping")
			defer release()
			begin := time.Now()
			res := shutdownAsync(c, context.Background())
			select {
			case err := <-res:
				if d := time.Since(begin); err != nil || d < confirmTimeout {
					t.Fatalf("err %v after %v", err, d)
				}
			case <-time.After(confirmTimeout + quick):
				t.Fatal("Shutdown hangs on a silent daemon")
			}
		})
	})
	t.Run("caller deadline", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			n := newPipeNet(t)
			srv := n.server()
			c := dialPipeT(t, n)
			_, release := srv.Hold("ping")
			defer release()
			err := c.Shutdown(shortCtx(t, 100*time.Millisecond))
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal(err)
			}
		})
	})
}

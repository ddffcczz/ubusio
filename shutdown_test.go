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
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		ctx := ctxT(t)
		server := dialPipeT(t, n)
		other := dialPipeT(t, n)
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
	})
}

// The handler context is cancelled by a forced Shutdown, so a handler
// that honours it ends.
func TestShutdownCancelsHandlerContext(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		ctx := ctxT(t)
		server := dialPipeT(t, n)
		other := dialPipeT(t, n)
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
	})
}

// Graceful: a slow handler that finishes gets to reply before the
// connection closes.
func TestShutdownWaitsForSlowHandler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		ctx := ctxT(t)
		server := dialPipeT(t, n)
		caller := dialPipeT(t, n)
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
	})
}

// A deferred request that is completed later is waited for.
func TestShutdownWaitsForDeferredRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		ctx := ctxT(t)
		server := dialPipeT(t, n)
		caller := dialPipeT(t, n)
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
	})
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
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		ctx := ctxT(t)
		server := dialPipeT(t, n)
		caller := dialPipeT(t, n)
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
	})
}

// Close while the connection is being re-established stops it.
func TestCloseDuringReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		c := dialPipeT(t, n, WithReconnect(ExponentialBackoff(10*time.Millisecond, 50*time.Millisecond)))
		c.AddObject(ctxT(t), "svc", nil)
		srv.Close() // the daemon is gone: the connection keeps trying
		time.Sleep(150 * time.Millisecond)
		within(t, 2*time.Second, "Close during reconnect", func() { c.Close() })
		expectNoLeakedGoroutines(t)
	})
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

// A restore stuck in ubusd does not make Shutdown ignore its context.
func TestShutdownDeadlineWithHungRestore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		ctx := ctxT(t)
		c := dialPipeT(t, n, WithReconnect(func(int) time.Duration { return 100 * time.Millisecond }))
		other := dialPipeT(t, n)
		_, started, _ := heldObject(t, c, "svc")
		if _, err := c.Monitor(ctx, func(MonitorEvent) {}); err != nil {
			t.Fatal(err)
		}
		go other.Call(ctx, "svc", "m", nil)
		await(t, started, "handler")
		srv = n.restart()
		seen, release := srv.Hold("add")
		defer release()
		await(t, seen, "restore of the monitor")
		sctx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
		start := time.Now()
		err := recvErr(t, shutdownAsync(c, sctx), "Shutdown")
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v", err)
		}
		if d := time.Since(start); d > quick {
			t.Fatalf("Shutdown took %v", d)
		}
	})
}

// Results are per caller: the one whose context ended gets its error,
// the other ErrShutdownAborted; later calls get nil.
func TestShutdownResultsPerCaller(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, longFirst := range []bool{false, true} {
			n := newPipeNet(t)
			ctx := ctxT(t)
			c := dialPipeT(t, n)
			other := dialPipeT(t, n)
			_, started, _ := heldObject(t, c, "svc")
			go other.Call(ctx, "svc", "m", nil)
			await(t, started, "handler")
			short, cancel1 := context.WithTimeout(ctx, 200*time.Millisecond)
			long, cancel2 := context.WithTimeout(ctx, 8*time.Second)
			var shortCh, longCh chan error
			if longFirst {
				longCh = shutdownAsync(c, long)
				waitFor(t, func() bool { return draining(c) })
				shortCh = shutdownAsync(c, short)
			} else {
				shortCh = shutdownAsync(c, short)
				waitFor(t, func() bool { return draining(c) })
				longCh = shutdownAsync(c, long)
			}
			if err := recvErr(t, shortCh, "short Shutdown"); !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrShutdownAborted) {
				t.Fatalf("short: %v", err)
			}
			if err := recvErr(t, longCh, "long Shutdown"); !errors.Is(err, ErrShutdownAborted) || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("long: %v", err)
			}
			if err := c.Shutdown(ctx); err != nil {
				t.Fatalf("after forced completion: %v", err)
			}
			cancel1()
			cancel2()
		}
	})
}

func TestCloseDuringShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		ctx := ctxT(t)
		c := dialPipeT(t, n)
		other := dialPipeT(t, n)
		_, started, _ := heldObject(t, c, "svc")
		go other.Call(ctx, "svc", "m", nil)
		await(t, started, "handler")
		res := shutdownAsync(c, ctx)
		waitFor(t, func() bool { return draining(c) })
		within(t, quick, "Close", func() { c.Close() })
		if err := recvErr(t, res, "Shutdown"); !errors.Is(err, ErrShutdownAborted) {
			t.Fatalf("got %v", err)
		}
	})
}

type ctxName struct{}

// A caller whose own context ended returns that, even if it learns of
// another caller's force at the same moment.
func TestShutdownOwnContextWinsOverForce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		ctx := ctxT(t)
		loser, cancelLoser := context.WithCancel(context.WithValue(ctx, ctxName{}, "loser"))
		defer cancelLoser()
		c := dialPipeT(t, n, withHooks(testHooks{beforeResult: func(ctx context.Context) {
			if ctx.Value(ctxName{}) == "loser" {
				cancelLoser() // expires after the forced close woke it
			}
		}}))
		other := dialPipeT(t, n)
		_, started, _ := heldObject(t, c, "svc")
		go other.Call(ctx, "svc", "m", nil)
		await(t, started, "handler")
		res := shutdownAsync(c, loser)
		waitFor(t, func() bool { return draining(c) })
		c.Close()
		if err := recvErr(t, res, "Shutdown"); !errors.Is(err, context.Canceled) || errors.Is(err, ErrShutdownAborted) {
			t.Fatalf("got %v", err)
		}
	})
}

// A drain that completed wins over a context that ends afterwards.
func TestShutdownGracefulWinsOverLateExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		sctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var c *Conn
		c = dialPipeT(t, n, withHooks(testHooks{beforeResult: func(context.Context) {
			<-c.torn
			cancel()
		}}))
		if err := c.Shutdown(sctx); err != nil {
			t.Fatalf("got %v", err)
		}
		if err := c.Shutdown(ctxT(t)); err != nil {
			t.Fatalf("after graceful completion: %v", err)
		}
	})
}

// A handler of one connection may shut down another one.
func TestShutdownOtherConnFromHandler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		ctx := ctxT(t)
		a, b := dialPipeT(t, n), dialPipeT(t, n)
		caller := dialPipeT(t, n)
		res := make(chan error, 1)
		if _, err := a.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(hctx context.Context, r *Request) error {
			res <- b.Shutdown(hctx)
			return nil
		}}}); err != nil {
			t.Fatal(err)
		}
		if _, err := caller.Call(ctx, "svc", "m", nil); err != nil {
			t.Fatal(err)
		}
		if err := <-res; err != nil {
			t.Fatalf("got %v", err)
		}
	})
}

// With the daemon unavailable, only the reconnect loop dials, and
// nothing dials once Shutdown has started; waiting requests fail.
func TestNoDialsAfterShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		ctx := ctxT(t)
		c := dialPipeT(t, n, WithReconnect(func(int) time.Duration { return 20 * time.Millisecond }))
		srv, _ = n.restartRefusing()
		waitFor(t, func() bool { return c.ID() == 0 && srv.DialCount() >= 2 })
		pending := make(chan error, 1)
		go func() { _, err := c.Lookup(ctx, "x"); pending <- err }()
		before, start := srv.DialCount(), time.Now()
		time.Sleep(200 * time.Millisecond)
		// The waiting request does not make the dialing faster: one attempt
		// per backoff period (16ms with the largest jitter) at most, however
		// long a loaded machine slept.
		dials := srv.DialCount() - before
		if most := int(time.Since(start)/(16*time.Millisecond)) + 2; dials > most {
			t.Fatalf("%d dials in %v with a 20ms backoff", dials, time.Since(start))
		}
		if err := recvErr(t, shutdownAsync(c, ctx), "Shutdown"); err != nil {
			t.Fatal(err)
		}
		if err := recvErr(t, pending, "pending request"); !errors.Is(err, ErrShuttingDown) && !errors.Is(err, ErrClosed) {
			t.Fatalf("pending request: %v", err)
		}
		// The daemon counts a connection when it gets round to accepting it.
		time.Sleep(100 * time.Millisecond)
		after := srv.DialCount()
		time.Sleep(200 * time.Millisecond)
		if n := srv.DialCount(); n != after {
			t.Fatalf("dials after Shutdown: %d -> %d", after, n)
		}
	})
}

// The link lost while draining is not re-established; calls of handlers
// then fail at once.
func TestNoReconnectWhileDraining(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		ctx := ctxT(t)
		c := dialPipeT(t, n, WithReconnect(func(int) time.Duration { return 5 * time.Millisecond }))
		other := dialPipeT(t, n)
		lost := make(chan struct{})
		callErr := make(chan error, 1)
		started := make(chan struct{})
		if _, err := c.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(hctx context.Context, r *Request) error {
			close(started)
			<-lost
			_, err := c.Lookup(hctx, "x")
			callErr <- err
			return nil
		}}}); err != nil {
			t.Fatal(err)
		}
		go other.Call(ctx, "svc", "m", nil)
		await(t, started, "handler")
		res := shutdownAsync(c, ctx)
		waitFor(t, func() bool { return draining(c) })
		before := srv.DialCount()
		srv.DropClients() // the daemon stays reachable
		waitFor(t, func() bool { return c.ID() == 0 })
		close(lost)
		if err := recvErr(t, callErr, "handler call"); !errors.Is(err, ErrShuttingDown) {
			t.Fatalf("call of the handler with the link down: %v", err)
		}
		if err := recvErr(t, res, "Shutdown"); err != nil {
			t.Fatal(err)
		}
		time.Sleep(100 * time.Millisecond)
		// Only "other" reconnects, if anybody: it has no reconnect option.
		if n := srv.DialCount(); n != before {
			t.Fatalf("%d dials while draining", n-before)
		}
	})
}

// While draining the connection keeps working for what already runs:
// handlers call out and reply, requests in flight complete, external
// calls and registrations are refused, and the transport closes last.
func TestDrainingKeepsTransport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		ctx := ctxT(t)
		c := dialPipeT(t, n)
		other := dialPipeT(t, n)
		if _, err := other.AddObject(ctx, "dep", []Method{
			{Name: "get", Handler: func(_ context.Context, r *Request) error { return r.Reply(map[string]any{"v": int32(42)}) }},
			{Name: "slow", Handler: func(_ context.Context, r *Request) error { return r.Reply(map[string]any{"v": int32(7)}) }},
		}); err != nil {
			t.Fatal(err)
		}
		started, proceed := make(chan struct{}), make(chan struct{})
		if _, err := c.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(hctx context.Context, r *Request) error {
			close(started)
			<-proceed
			t2, err := c.Call(hctx, "dep", "get", nil)
			if err != nil {
				return err
			}
			return r.Reply(t2)
		}}}); err != nil {
			t.Fatal(err)
		}
		reply := make(chan error, 1)
		go func() {
			tab, err := other.Call(ctx, "svc", "m", nil)
			if err == nil {
				if v, _ := tab.Int("v"); v != 42 {
					err = errors.New("wrong reply")
				}
			}
			reply <- err
		}()
		await(t, started, "handler")
		// A request in flight before Shutdown.
		seen, release := srv.Hold("slow")
		inflight := make(chan error, 1)
		go func() {
			tab, err := c.Call(ctx, "dep", "slow", nil)
			if err == nil {
				if v, _ := tab.Int("v"); v != 7 {
					err = errors.New("wrong reply")
				}
			}
			inflight <- err
		}()
		await(t, seen, "request in flight")
		res := shutdownAsync(c, ctx)
		waitFor(t, func() bool { return draining(c) })
		if _, err := c.Call(ctx, "dep", "get", nil); !errors.Is(err, ErrShuttingDown) {
			t.Fatalf("external call: %v", err)
		}
		if err := c.Send(ctx, "x", nil); !errors.Is(err, ErrShuttingDown) {
			t.Fatalf("external send: %v", err)
		}
		if _, err := c.AddObject(ctx, "late", nil); !errors.Is(err, ErrShuttingDown) {
			t.Fatalf("registration: %v", err)
		}
		if _, err := c.Listen(ctx, func(Event) {}, "x"); !errors.Is(err, ErrShuttingDown) {
			t.Fatalf("registration: %v", err)
		}
		close(proceed)
		if err := recvErr(t, reply, "caller of the running handler"); err != nil {
			t.Fatal(err)
		}
		// The call in flight is still waited for: the transport stays open.
		select {
		case err := <-res:
			t.Fatalf("Shutdown returned with a request in flight: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
		if c.ID() == 0 {
			t.Fatal("transport closed before the drain completed")
		}
		release()
		if err := recvErr(t, inflight, "request in flight"); err != nil {
			t.Fatal(err)
		}
		if err := recvErr(t, res, "Shutdown"); err != nil {
			t.Fatal(err)
		}
	})
}

// A session restored while Shutdown starts is not installed.
func TestShutdownBeforeInstall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		ctx := ctxT(t)
		var armed atomic.Bool
		var installed atomic.Int32
		res := make(chan error, 1)
		var c *Conn
		c = dialPipeT(t, n, WithReconnect(func(int) time.Duration { return 50 * time.Millisecond }),
			OnReconnect(func(*Conn, error) { installed.Add(1) }),
			withHooks(testHooks{beforeInstall: func() {
				if armed.Swap(false) {
					go func() { res <- c.Shutdown(context.Background()) }()
					for !draining(c) && !c.isClosed() {
						time.Sleep(time.Millisecond)
					}
				}
			}}))
		var delivered atomic.Int32
		if _, err := c.Listen(ctx, func(Event) { delivered.Add(1) }, "ev.*"); err != nil {
			t.Fatal(err)
		}
		if _, err := c.Monitor(ctx, func(MonitorEvent) { delivered.Add(1) }); err != nil {
			t.Fatal(err)
		}
		armed.Store(true)
		srv = n.restart()
		if err := recvErr(t, res, "Shutdown"); err != nil {
			t.Fatal(err)
		}
		before := delivered.Load()
		time.Sleep(50 * time.Millisecond)
		if installed.Load() != 0 {
			t.Fatal("the restored session was installed after Shutdown started")
		}
		waitFor(t, func() bool { return srv.ClientCount() == 0 })
		if srv.PatternCount() != 0 || srv.MonitorCount() != 0 {
			t.Fatalf("patterns %d, monitors %d", srv.PatternCount(), srv.MonitorCount())
		}
		dialPipeT(t, n).Send(ctx, "ev.x", nil)
		time.Sleep(50 * time.Millisecond)
		if delivered.Load() != before {
			t.Fatal("deliveries after Shutdown")
		}
	})
}

// Every late request is answered, however many arrive, before Shutdown
// returns.
func TestLateInvokesAllAnswered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		ctx := ctxT(t)
		c := dialPipeT(t, n)
		peer := newRawPeerPipe(t, srv)
		obj, started, release := heldObject(t, c, "svc")
		body := rawAttrs(nil).u32(attrObjID, obj.ID()).str(attrMethod, "m").raw(attrData, nil)
		peer.send(msgInvoke, 1, obj.ID(), body)
		await(t, started, "handler")
		res := shutdownAsync(c, ctx)
		waitFor(t, func() bool { return draining(c) })
		// Let the refusals pile up behind a write in progress.
		wlock := c.sessionNow().wlock
		wlock <- struct{}{}
		const lateInvokes = 100
		for i := range lateInvokes {
			peer.send(msgInvoke, uint16(100+i), obj.ID(), body)
		}
		time.Sleep(300 * time.Millisecond)
		<-wlock
		got := map[uint16]bool{}
		for len(got) < lateInvokes {
			m := peer.recv()
			if m.typ == msgStatus && m.seq >= 100 {
				if st := Status(beU32(m.attrs[attrStatus])); st != StatusNotFound {
					t.Fatalf("status %v", st)
				}
				got[m.seq] = true
			}
		}
		release()
		if err := recvErr(t, res, "Shutdown"); err != nil {
			t.Fatal(err)
		}
		if d := c.Stats().DroppedReplies; d != 0 {
			t.Fatalf("%d replies dropped", d)
		}
	})
}

func beU32(b []byte) uint32 {
	if len(b) != 4 {
		return 0
	}
	return uint32(b[0])<<24 | uint32(b[1])<<16 | uint32(b[2])<<8 | uint32(b[3])
}

// A notification that arrives for a subscriber of a draining connection
// is refused.
func TestDrainingRefusesNotifications(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		ctx := ctxT(t)
		c := dialPipeT(t, n)
		pub := dialPipeT(t, n)
		obj, err := pub.AddObject(ctx, "pub", nil)
		if err != nil {
			t.Fatal(err)
		}
		var runs atomic.Int32
		if _, err := c.Subscribe(ctx, "pub", func(context.Context, *Request) error { runs.Add(1); return nil }); err != nil {
			t.Fatal(err)
		}
		c.worker.work.closeGate() // draining, before the subscription is ended
		rs, err := obj.NotifyWait(ctx, "n", nil)
		if err != nil || len(rs) != 1 || rs[0].Status != StatusNotFound || runs.Load() != 0 {
			t.Fatalf("%+v %v, runs %d", rs, err, runs.Load())
		}
	})
}

// A registration in flight when Shutdown starts is waited for and
// completes.
func TestShutdownWaitsForRegistrationInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		ctx := ctxT(t)
		c := dialPipeT(t, n)
		seen, release := srv.Hold("register")
		defer release()
		listen := make(chan error, 1)
		go func() { _, err := c.Listen(ctx, func(Event) {}, "x"); listen <- err }()
		await(t, seen, "registration")
		res := shutdownAsync(c, ctx)
		waitFor(t, func() bool { return draining(c) })
		select {
		case err := <-res:
			t.Fatalf("Shutdown returned with a request in flight: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
		release()
		if err := recvErr(t, listen, "Listen"); err != nil {
			t.Fatal(err)
		}
		if err := recvErr(t, res, "Shutdown"); err != nil {
			t.Fatal(err)
		}
	})
}

// A call admitted before Shutdown completes, also between its lookup and
// its invocation.
func TestShutdownWaitsForCallBetweenRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		ctx := ctxT(t)
		at, proceed := make(chan struct{}), make(chan struct{})
		c := dialPipeT(t, n, withHooks(testHooks{afterLookup: func() {
			close(at)
			<-proceed
		}}))
		other := dialPipeT(t, n)
		if _, err := other.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(context.Context, *Request) error { return nil }}}); err != nil {
			t.Fatal(err)
		}
		call := make(chan error, 1)
		go func() { _, err := c.Call(ctx, "svc", "m", nil); call <- err }()
		await(t, at, "lookup")
		res := shutdownAsync(c, ctx)
		waitFor(t, func() bool { return draining(c) })
		select {
		case err := <-res:
			t.Fatalf("Shutdown returned between the requests of a call: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
		close(proceed)
		if err := recvErr(t, call, "call"); err != nil {
			t.Fatal(err)
		}
		if err := recvErr(t, res, "Shutdown"); err != nil {
			t.Fatal(err)
		}
	})
}

// A peer that keeps invoking an object of a draining connection gets
// refusals but cannot delay Shutdown. The hook keeps the reply queue
// from ever running empty: every reply written brings the next request.
func TestInvokeStreamDoesNotHoldShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		var stream atomic.Bool
		var next func()
		c := dialPipeT(t, n, withHooks(testHooks{beforeReply: func() {
			if stream.Load() {
				next()
			}
		}}))
		obj, started, release := heldObject(t, c, "svc")
		p := newRawPeerPipe(t, srv)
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
			for range 1000 {
				s.out.mu.Lock()
				frames := s.out.frames
				s.out.mu.Unlock()
				if frames > 0 {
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
	})
}

// Shutdown waits for the refusals owed when the work is done.
func TestShutdownFlushesOwedReplies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		var block atomic.Bool
		writing := make(chan struct{}, 8)
		unblock := make(chan struct{})
		c := dialPipeT(t, n, withHooks(testHooks{beforeReply: func() {
			if block.Load() {
				writing <- struct{}{}
				<-unblock
			}
		}}))
		obj, started, release := heldObject(t, c, "svc")
		p := newRawPeerPipe(t, srv)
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
	})
}

// Shutdown during the restore of a monitor does not wait for the daemon
// to answer a compensating removal.
func TestShutdownDuringMonitorRestore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		c := dialPipeT(t, n, quickBackoff())
		if _, err := c.Monitor(ctxT(t), func(MonitorEvent) {}); err != nil {
			t.Fatal(err)
		}
		srv, admit := n.restartRefusing()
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
	})
}

// Shutdown does not touch a registration somebody else is changing.
func TestShutdownWaitsForListenerOperation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		ctx := ctxT(t)
		c := dialPipeT(t, n)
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
	})
}

// Work that appears while Shutdown flushes the last replies is waited for.
func TestDrainRechecksAfterFlush(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		ctx := ctxT(t)
		var armed atomic.Bool
		atReply, goOn := make(chan struct{}, 1), make(chan struct{})
		c := dialPipeT(t, n, withHooks(testHooks{beforeReply: func() {
			if armed.Load() {
				select {
				case atReply <- struct{}{}:
				default:
				}
				<-goOn
			}
		}}))
		caller := dialPipeT(t, n)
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
	})
}

// A creation counts as work from start to end, so that Shutdown cannot
// close the connection between two of its requests.
func TestRegistrationIsOutstandingWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		c := dialPipeT(t, n)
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
	})
}

// Work queued when Shutdown starts runs and is answered: method calls,
// a deferred one among them, a notification waited for and events.
func TestShutdownCompletesQueuedWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		ctx := ctxT(t)
		c := dialPipeT(t, n, WithHandlerWorkers(1, 64))
		other := dialPipeT(t, n)
		_, started, release := heldObject(t, c, "busy")
		var calls, events, notes atomic.Int32
		o, err := c.AddObject(ctx, "svc", []Method{
			{Name: "m", Handler: func(context.Context, *Request) error { calls.Add(1); return nil }},
			{Name: "d", Handler: func(_ context.Context, r *Request) error {
				r.Defer()
				go func() { time.Sleep(50 * time.Millisecond); calls.Add(1); r.Complete(nil) }()
				return nil
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		l, err := c.Listen(ctx, func(Event) { events.Add(1) }, "e")
		if err != nil {
			t.Fatal(err)
		}
		src, err := other.AddObject(ctx, "src", []Method{{Name: "m", Handler: func(context.Context, *Request) error { return nil }}})
		if err != nil {
			t.Fatal(err)
		}
		s, err := c.NewSubscriber(ctx, func(context.Context, *Request) error { notes.Add(1); return nil })
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Subscribe(ctx, "src"); err != nil {
			t.Fatal(err)
		}
		go other.Call(ctx, "busy", "m", nil)
		await(t, started, "handler")
		results := make(chan error, 16)
		for _, m := range []string{"m", "m", "m", "m", "d"} {
			go func() { _, err := other.Call(ctx, "svc", m, nil); results <- err }()
		}
		for range 3 {
			if err := other.Send(ctx, "e", nil); err != nil {
				t.Fatal(err)
			}
		}
		notified := make(chan error, 1)
		go func() {
			res, err := src.NotifyWait(ctx, "n", nil)
			if err == nil && (len(res) != 1 || !res[0].Done || res[0].Status != 0) {
				err = errors.New("subscriber did not answer")
			}
			notified <- err
		}()
		queued := func(q *orderedQueue) int {
			q.mu.Lock()
			defer q.mu.Unlock()
			return len(q.pending)
		}
		waitFor(t, func() bool {
			o.pmu.Lock()
			n := len(o.pending)
			o.pmu.Unlock()
			return n == 5 && queued(l.queue) == 3 && queued(s.queue) == 1
		})
		res := shutdownAsync(c, ctx)
		waitFor(t, c.draining)
		pending(t, res, "Shutdown")
		release()
		if err := recvErr(t, res, "Shutdown"); err != nil {
			t.Fatal(err)
		}
		for range 5 {
			if err := recvErr(t, results, "call"); err != nil {
				t.Error(err)
			}
		}
		if err := recvErr(t, notified, "NotifyWait"); err != nil {
			t.Error(err)
		}
		if calls.Load() != 5 || events.Load() != 3 || notes.Load() != 1 {
			t.Fatalf("calls %d, events %d, notifications %d", calls.Load(), events.Load(), notes.Load())
		}
	})
}

// The round trip that ends a drain begins only after the replies owed at
// that point have been written, so that it covers them.
func TestDrainConfirmsAfterOwedReplies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		var armed atomic.Bool
		writing, resume := make(chan struct{}, 1), make(chan struct{})
		unblock := sync.OnceFunc(func() { close(resume) })
		c := dialPipeT(t, n, withHooks(testHooks{beforeReply: func() {
			if armed.Load() {
				select {
				case writing <- struct{}{}:
				default:
				}
				<-resume
			}
		}}))
		defer unblock() // before the cleanups, which close c
		caller := dialPipeT(t, n)
		reqs := make(chan *Request, 1)
		o, err := c.AddObject(ctxT(t), "svc", []Method{{Name: "m", Handler: func(_ context.Context, r *Request) error {
			r.Defer()
			reqs <- r
			return nil
		}}})
		if err != nil {
			t.Fatal(err)
		}
		go caller.CallID(ctxT(t), o.ID(), "m", nil)
		r := <-reqs
		res := shutdownAsync(c, ctxT(t))
		waitFor(t, c.draining)
		pinged, release := srv.Hold("ping")
		defer release()
		armed.Store(true)
		refused := make(chan error, 1)
		go func() { _, err := caller.CallID(ctxT(t), o.ID(), "m", nil); refused <- err }()
		await(t, writing, "owed refusal")
		if err := r.Complete(nil); err != nil && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		select {
		case <-pinged:
			t.Fatal("round trip began before the owed reply was written")
		case <-time.After(200 * time.Millisecond):
		}
		armed.Store(false)
		unblock()
		await(t, pinged, "round trip")
		pending(t, res, "Shutdown")
		release()
		if err := recvErr(t, res, "Shutdown"); err != nil {
			t.Fatal(err)
		}
		if err := recvErr(t, refused, "refused call"); !errors.Is(err, StatusNotFound) {
			t.Fatal(err)
		}
	})
}

// Conn.Subscribe is one operation for Shutdown too: the drain does not
// close the connection between its two steps.
func TestShutdownWaitsForConnSubscribe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		at, resume := make(chan struct{}, 1), make(chan struct{})
		unblock := sync.OnceFunc(func() { close(resume) })
		c := dialPipeT(t, n, withHooks(testHooks{subscriberMade: func() {
			at <- struct{}{}
			<-resume
		}}))
		defer unblock()
		other := dialPipeT(t, n)
		method := func(context.Context, *Request) error { return nil }
		if _, err := other.AddObject(ctxT(t), "src", []Method{{Name: "m", Handler: method}}); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { _, err := c.Subscribe(ctxT(t), "src", method); done <- err }()
		await(t, at, "subscriber")
		res := shutdownAsync(c, ctxT(t))
		pending(t, res, "Shutdown")
		unblock()
		if err := recvErr(t, done, "Subscribe"); !errors.Is(err, ErrShuttingDown) {
			t.Fatal(err)
		}
		if err := recvErr(t, res, "Shutdown"); err != nil {
			t.Fatal(err)
		}
	})
}

// A subscription under way when Shutdown starts is waited for: it
// completes, and is not cut off by the drain closing the connection.
func TestShutdownWaitsForSubscription(t *testing.T) {
	type subscribe func(ctx context.Context, s *Subscriber, id uint32) error
	for name, do := range map[string]subscribe{
		"Subscribe":   func(ctx context.Context, s *Subscriber, _ uint32) error { return s.Subscribe(ctx, "src") },
		"Watch":       func(ctx context.Context, s *Subscriber, _ uint32) error { return s.Watch(ctx, "src") },
		"SubscribeID": func(ctx context.Context, s *Subscriber, id uint32) error { return s.SubscribeID(ctx, id) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := newPipeNet(t)
				var armed atomic.Bool
				at, resume := make(chan struct{}, 1), make(chan struct{})
				unblock := sync.OnceFunc(func() { close(resume) })
				c := dialPipeT(t, n, withHooks(testHooks{registering: func() {
					if armed.CompareAndSwap(true, false) {
						at <- struct{}{}
						<-resume
					}
				}}))
				defer unblock()
				other := dialPipeT(t, n)
				method := func(context.Context, *Request) error { return nil }
				o, err := other.AddObject(ctxT(t), "src", []Method{{Name: "m", Handler: method}})
				if err != nil {
					t.Fatal(err)
				}
				s, err := c.NewSubscriber(ctxT(t), method)
				if err != nil {
					t.Fatal(err)
				}
				armed.Store(true)
				done := make(chan error, 1)
				go func() { done <- do(ctxT(t), s, o.ID()) }()
				await(t, at, "subscription")
				res := shutdownAsync(c, ctxT(t))
				waitFor(t, c.draining)
				pending(t, res, "Shutdown")
				unblock()
				if err := recvErr(t, done, name); err != nil {
					t.Fatal(err)
				}
				if err := recvErr(t, res, "Shutdown"); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

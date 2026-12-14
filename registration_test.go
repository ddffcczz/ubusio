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
)

func queuesWithBacklog(c *Conn) int {
	c.worker.mu.Lock()
	defer c.worker.mu.Unlock()
	return len(c.worker.queues)
}

// Failed registrations leave nothing behind.
func TestFailedRegistrationsLeaveNoQueues(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv)
	if _, err := dialT(t, srv).AddObject(ctx, "taken", nil); err != nil {
		t.Fatal(err)
	}
	srv.SetNonRoot(true)
	dead, cancel := context.WithCancel(ctx)
	cancel()
	for i := 0; i < 1000; i++ {
		if _, err := c.AddObject(ctx, "taken", nil, OnSubscribers(func(bool) {})); err == nil {
			t.Fatal("AddObject")
		}
		if _, err := c.Listen(dead, func(Event) {}, "x"); err == nil {
			t.Fatal("Listen")
		}
		if _, err := c.Monitor(ctx, func(MonitorEvent) {}); err == nil {
			t.Fatal("Monitor")
		}
	}
	// Registrations without queued work are not known to the pool either.
	srv.SetNonRoot(false)
	for i := 0; i < 100; i++ {
		if _, err := c.Listen(ctx, func(Event) {}, "y"); err != nil {
			t.Fatal(err)
		}
	}
	if n := queuesWithBacklog(c); n != 0 {
		t.Fatalf("%d queues left in the pool", n)
	}
}

// Object.Remove honours its context while queued calls are being refused
// and the daemon does not read.
func TestRemoveHonoursContext(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv, WithHandlerWorkers(1, 8))
	other := dialT(t, srv)
	obj, started, release := heldObject(t, c, "svc")
	id := obj.ID()
	go other.CallID(ctx, id, "m", nil)
	await(t, started, "handler")
	go other.CallID(ctx, id, "m", nil)
	waitFor(t, func() bool { return c.Stats().BufferedBytes > 256 })
	resume, _ := blockWrites(t, srv, c)
	dead, cancel := context.WithCancel(ctx)
	cancel()
	var err error
	within(t, quick, "Remove with a cancelled context", func() { err = obj.Remove(dead) })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	resume()
	release()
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

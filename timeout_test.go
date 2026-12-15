package ubusio

import (
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
)

// Bug: a cancelled context was only noticed after every buffered reply
// had been processed.
func TestCancelStopsBufferedReplies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		peer := newRawPeerPipe(t, srv)
		objID := peer.addObject("stream")
		c := dialPipeT(t, n)
		sent := make(chan struct{})
		go func() {
			inv := peer.recv()
			for i := range 200 {
				peer.replyData(inv, blobmsg.Table{{Name: "i", Value: int32(i)}})
			}
			peer.replyStatus(inv, StatusOK)
			close(sent)
		}()
		cctx, cancel := context.WithCancel(ctxT(t))
		callbacks := 0
		err := c.CallIDEach(cctx, objID, "m", nil, func(blobmsg.Table) error {
			callbacks++
			if callbacks == 1 {
				<-sent // all replies are buffered now
				time.Sleep(50 * time.Millisecond)
				cancel()
			}
			return nil
		})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v", err)
		}
		if callbacks != 1 {
			t.Fatalf("callback ran %d times after cancellation", callbacks)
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
	})
}

type publicOp struct {
	name string
	run  func(ctx context.Context) error
}

// registrationOps are the public operations that create something on c.
func registrationOps(c *Conn) []publicOp {
	return []publicOp{
		{"AddObject", func(ctx context.Context) error { _, err := c.AddObject(ctx, "new", nil); return err }},
		{"Listen", func(ctx context.Context) error { _, err := c.Listen(ctx, func(Event) {}, "x"); return err }},
		{"Monitor", func(ctx context.Context) error { _, err := c.Monitor(ctx, func(MonitorEvent) {}); return err }},
		{"NewSubscriber", func(ctx context.Context) error { _, err := c.NewSubscriber(ctx, noopHandler); return err }},
		{"Conn.Subscribe", func(ctx context.Context) error { _, err := c.Subscribe(ctx, "src", noopHandler); return err }},
	}
}

// usedOps adds the operations on an object and a subscriber that exist
// already.
func usedOps(t *testing.T, c *Conn) []publicOp {
	t.Helper()
	obj, err := c.AddObject(ctxT(t), "own", nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := c.NewSubscriber(ctxT(t), noopHandler)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Watch(ctxT(t), "absent"); err != nil {
		t.Fatal(err)
	}
	return allOps(c, obj, s)
}

func allOps(c *Conn, obj *Object, s *Subscriber) []publicOp {
	return append(registrationOps(c),
		publicOp{"Notify", func(ctx context.Context) error { return obj.Notify(ctx, "n", nil) }},
		publicOp{"NotifyWait", func(ctx context.Context) error { _, err := obj.NotifyWait(ctx, "n", nil); return err }},
		publicOp{"Watch", func(ctx context.Context) error { return s.Watch(ctx, "other") }},
		publicOp{"Subscriber.Subscribe", func(ctx context.Context) error { return s.Subscribe(ctx, "src") }},
		publicOp{"SubscribeID", func(ctx context.Context) error { return s.SubscribeID(ctx, 12345) }},
	)
}

func opNames(ops []publicOp) []string {
	names := make([]string, len(ops))
	for i, op := range ops {
		names[i] = op.name
	}
	return names
}

// runEachOp runs f for every operation in a subtest of its own, in a
// bubble of its own with the operations newOps makes there: a bubble
// cannot hold subtests.
func runEachOp(t *testing.T, names []string, newOps func(t *testing.T) []publicOp, f func(t *testing.T, op publicOp)) {
	for i, name := range names {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { f(t, newOps(t)[i]) })
		})
	}
}

// lostLink returns a connection whose ubusd went away, with operations on
// it, and the network to bring ubusd back on.
func lostLink(t *testing.T, opts ...Option) (*Conn, []publicOp, *pipeNet) {
	t.Helper()
	n := newPipeNet(t)
	c := dialPipeT(t, n, append(opts, quickBackoff())...)
	ops := usedOps(t, c)
	n.stopServer()
	synctest.Wait()
	if c.ID() != 0 {
		t.Fatal("connection did not notice the loss of ubusd")
	}
	return c, ops, n
}

// silentDial connects to a peer that never greets.
func silentDial(t *testing.T) func(context.Context) (net.Conn, error) {
	return func(context.Context) (net.Conn, error) {
		nc, peer := net.Pipe()
		t.Cleanup(func() { peer.Close() })
		return nc, nil
	}
}

// The default request timeout bounds the wait for a new connection in
// every operation.
func TestDefaultTimeoutWaitingForReconnect(t *testing.T) {
	newOps := func(t *testing.T) []publicOp {
		_, ops, _ := lostLink(t, WithRequestTimeout(testTimeout))
		return ops
	}
	runEachOp(t, opNames(allOps(nil, nil, nil)), newOps, func(t *testing.T, op publicOp) {
		wantDefaultTimeout(t, func() error { return op.run(context.Background()) })
	})
}

func TestDefaultTimeoutWaitingForLazyConnect(t *testing.T) {
	newOps := func(t *testing.T) []publicOp {
		c, err := Dial(ctxT(t), withDial(silentDial(t)), WithLazyConnect(), WithRequestTimeout(testTimeout))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		return registrationOps(c)
	}
	runEachOp(t, opNames(registrationOps(nil)), newOps, func(t *testing.T, op publicOp) {
		wantDefaultTimeout(t, func() error { return op.run(context.Background()) })
	})
}

// A caller's own deadline replaces the default timeout also while there is
// no connection.
func TestOwnDeadlineWaitingForReconnect(t *testing.T) {
	newOps := func(t *testing.T) []publicOp {
		_, ops, _ := lostLink(t, WithRequestTimeout(50*time.Millisecond))
		return ops
	}
	runEachOp(t, opNames(allOps(nil, nil, nil)), newOps, func(t *testing.T, op publicOp) {
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer cancel()
		start := time.Now()
		err := op.run(ctx)
		if d := time.Since(start); !errors.Is(err, context.DeadlineExceeded) || d < 200*time.Millisecond {
			t.Fatalf("got %v after %v", err, d)
		}
	})
}

// With the default timeout disabled the operations wait for the
// connection.
func TestNoTimeoutWaitingForReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, ops, n := lostLink(t, WithRequestTimeout(0))
		res := make([]<-chan error, len(ops))
		for i, op := range ops {
			res[i] = start(func() error { return op.run(context.Background()) })
		}
		time.Sleep(testTimeout)
		for i, op := range ops {
			pending(t, res[i], op.name)
		}
		n.startServer()
		for i, op := range ops {
			// What they answer depends on the order they run in.
			recvErr(t, res[i], op.name)
		}
	})
}

// The default request timeout bounds the wait for the registration lock,
// which a restore holds.
func TestDefaultTimeoutWaitingForRestore(t *testing.T) {
	newOps := func(t *testing.T) []publicOp {
		c := dialPipeT(t, newPipeNet(t), WithRequestTimeout(testTimeout))
		ops := usedOps(t, c)
		if err := c.regSem.Lock(ctxT(t)); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(c.regSem.Unlock)
		return ops
	}
	runEachOp(t, opNames(allOps(nil, nil, nil)), newOps, func(t *testing.T, op publicOp) {
		wantDefaultTimeout(t, func() error { return op.run(context.Background()) })
	})
}

// The stages of an operation share one default timeout.
func TestDefaultTimeoutNotResetBetweenStages(t *testing.T) {
	const total = time.Second
	for _, name := range []string{"AddObject", "Listen", "NewSubscriber", "Conn.Subscribe", "NotifyWait", "Subscriber.Subscribe", "SubscribeID"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := newPipeNet(t)
				c := dialPipeT(t, n, WithRequestTimeout(total))
				var run func(context.Context) error
				for _, op := range usedOps(t, c) {
					if op.name == name {
						run = op.run
					}
				}
				// ubusd answers nothing more, and the first stage takes
				// most of the time.
				stall(t, n.server(), c)
				if err := c.regSem.Lock(ctxT(t)); err != nil {
					t.Fatal(err)
				}
				begin := time.Now()
				res := start(func() error { return run(context.Background()) })
				time.Sleep(total * 7 / 10)
				c.regSem.Unlock()
				err := recvErr(t, res, name)
				if d := time.Since(begin); !errors.Is(err, context.DeadlineExceeded) || d < total || d > total*3/2 {
					t.Fatalf("got %v after %v", err, d)
				}
			})
		})
	}
}

// The default request timeout bounds a registration as a whole. With a
// longer deadline of the caller each of its requests has the time up to
// that deadline, and disabling the timeout disables it.
func TestRegistrationTimeoutWholeCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		c := dialPipeT(t, n, WithRequestTimeout(400*time.Millisecond))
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
		synctest.Wait()
		if srv.PatternCount() > patterns {
			t.Fatal("patterns of the abandoned registration left")
		}
		unbounded := dialPipeT(t, n, WithRequestTimeout(0))
		octx, cancel := unbounded.opContext(context.Background())
		defer cancel()
		if d, ok := octx.Deadline(); ok {
			t.Fatalf("deadline %v", d)
		}
	})
}

// Only the context of a handler that is running, or of a deferred request
// not yet completed, passes while draining.
func TestHandlerContextExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		ctx := ctxT(t)
		c := dialPipeT(t, n)
		caller := dialPipeT(t, n)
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
	})
}

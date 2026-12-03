//go:build unix

package ubusio

import (
	"context"
	"errors"
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
)

// Under concurrent load, every method call that passed the admission gate
// before Shutdown runs and is answered, including deferred ones and the
// calls their handlers make; nothing arriving after the transition is
// admitted. The same holds for outgoing calls.
func TestAdmissionGateConcurrent(t *testing.T) {
	rounds := 20
	var totalRan, totalRefused, totalOut int
	for round := 0; round < rounds; round++ {
		srv := startServer(t)
		dep := dialT(t, srv)
		var depSeen sync.Map
		if _, err := dep.AddObject(ctxT(t), "dep", []Method{{Name: "e", Handler: func(_ context.Context, r *Request) error {
			if id, ok := r.Args.Int("out"); ok {
				depSeen.Store(id, true)
			}
			return nil
		}}}); err != nil {
			t.Fatal(err)
		}
		var accepted, runs atomic.Int64
		c := dialT(t, srv, WithHandlerWorkers(2, 4096), withHooks(testHooks{accepted: func() { accepted.Add(1) }}))
		var ran sync.Map
		nested := func(hctx context.Context) error {
			_, err := c.Call(hctx, "dep", "e", nil)
			if err != nil {
				t.Errorf("call of a handler: %v", err)
			}
			return err
		}
		obj, err := c.AddObject(ctxT(t), "svc", []Method{{Name: "m", Handler: func(hctx context.Context, r *Request) error {
			id, _ := r.Args.Int("id")
			if _, twice := ran.LoadOrStore(id, true); twice {
				t.Error("ran twice")
			}
			runs.Add(1)
			if id%3 != 0 {
				return nested(hctx)
			}
			r.Defer()
			go func() {
				time.Sleep(time.Millisecond)
				r.Complete(nested(hctx))
			}()
			return nil
		}}})
		if err != nil {
			t.Fatal(err)
		}
		objID := obj.ID()
		open := func() bool {
			c.mu.Lock()
			defer c.mu.Unlock()
			return c.life == lifeOpen
		}
		type result struct {
			err  error
			late bool // started after the transition
		}
		var mu sync.Mutex
		in, out := map[int64]result{}, map[int64]result{}
		var next atomic.Int64
		stop := make(chan struct{})
		// Ends the calls nobody answers once the callee is gone.
		all, abandon := context.WithCancel(ctxT(t))
		var wg sync.WaitGroup
		load := func(into map[int64]result, call func(ctx context.Context, id int64) error) {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				id := next.Add(1)
				r := result{late: !open()}
				r.err = call(all, id)
				mu.Lock()
				into[id] = r
				mu.Unlock()
				if r.late {
					time.Sleep(200 * time.Microsecond)
				}
			}
		}
		for i := 0; i < 4; i++ {
			caller := dialT(t, srv)
			for j := 0; j < 4; j++ {
				wg.Add(1)
				go load(in, func(ctx context.Context, id int64) error {
					_, err := caller.CallID(ctx, objID, "m", blobmsg.Table{{Name: "id", Value: int32(id)}})
					return err
				})
			}
			wg.Add(1)
			go load(out, func(ctx context.Context, id int64) error {
				_, err := c.Call(ctx, "dep", "e", blobmsg.Table{{Name: "out", Value: int32(id)}})
				return err
			})
		}
		time.Sleep(time.Duration(rand.Intn(20000)) * time.Microsecond)
		if err := c.Shutdown(ctxT(t)); err != nil {
			t.Fatalf("round %d: Shutdown: %v", round, err)
		}
		time.Sleep(2 * time.Millisecond)
		close(stop)
		// The answers of admitted calls were taken by the daemon before
		// Shutdown returned: they arrive well within this.
		time.Sleep(500 * time.Millisecond)
		abandon()
		wg.Wait()

		if a, r := accepted.Load(), runs.Load(); a != r {
			t.Fatalf("round %d: %d calls admitted, %d run", round, a, r)
		}
		for id, r := range in {
			_, did := ran.Load(id)
			switch {
			case did && r.err != nil:
				t.Fatalf("round %d: admitted call %d not answered: %v", round, id, r.err)
			case !did && r.err == nil:
				t.Fatalf("round %d: call %d answered without running", round, id)
			case did && r.late:
				t.Fatalf("round %d: call %d admitted after the transition", round, id)
			}
			if did {
				totalRan++
			} else {
				totalRefused++
			}
		}
		for id, r := range out {
			_, got := depSeen.Load(id)
			switch {
			case got && r.err != nil:
				t.Fatalf("round %d: admitted outgoing call lost: %v", round, r.err)
			case r.late && r.err == nil:
				t.Fatalf("round %d: outgoing call admitted after the transition", round)
			case r.err != nil && !errors.Is(r.err, ErrShuttingDown) && !errors.Is(r.err, ErrClosed) && !errors.Is(r.err, context.Canceled):
				t.Fatalf("round %d: outgoing call: %v", round, r.err)
			}
			if got {
				totalOut++
			}
		}
		if n := c.Stats().OverloadedCalls; n != 0 {
			t.Fatalf("%d overloaded", n)
		}
		dep.Close()
	}
	t.Logf("%d rounds: %d calls admitted and answered, %d refused, %d outgoing completed", rounds, totalRan, totalRefused, totalOut)
}

// Work queued when Shutdown starts runs and is answered: method calls,
// a deferred one among them, a notification waited for and events.
func TestShutdownCompletesQueuedWork(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv, WithHandlerWorkers(1, 64))
	other := dialT(t, srv)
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
	for i := 0; i < 3; i++ {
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
	for i := 0; i < 5; i++ {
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
}

// A drain does not close before ubusd has taken the replies: it would be
// free to drop a client that is gone without reading them.
func TestShutdownWaitsForDaemonToTakeReplies(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv)
	caller := dialT(t, srv)
	reqs := make(chan *Request, 1)
	o, err := c.AddObject(ctxT(t), "svc", []Method{{Name: "m", Handler: func(_ context.Context, r *Request) error {
		r.Defer()
		reqs <- r
		return nil
	}}})
	if err != nil {
		t.Fatal(err)
	}
	answered := make(chan error, 1)
	go func() { _, err := caller.CallID(ctxT(t), o.ID(), "m", nil); answered <- err }()
	r := <-reqs
	resume := stall(t, srv, c) // before draining: stall sends a lookup
	res := shutdownAsync(c, ctxT(t))
	waitFor(t, c.draining)
	if err := r.Complete(nil); err != nil {
		t.Fatal(err)
	}
	pending(t, res, "Shutdown")
	resume()
	if err := recvErr(t, res, "Shutdown"); err != nil {
		t.Fatal(err)
	}
	if err := recvErr(t, answered, "call"); err != nil {
		t.Fatal(err)
	}
}

// The round trip that ends a drain begins only after the replies owed at
// that point have been written, so that it covers them.
func TestDrainConfirmsAfterOwedReplies(t *testing.T) {
	srv := startServer(t)
	var armed atomic.Bool
	writing, resume := make(chan struct{}, 1), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	c := dialT(t, srv, withHooks(testHooks{beforeReply: func() {
		if armed.Load() {
			select {
			case writing <- struct{}{}:
			default:
			}
			<-resume
		}
	}}))
	defer unblock() // before the cleanups, which close c
	caller := dialT(t, srv)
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
}

// A daemon that never answers delays a drain by confirmTimeout at most,
// also without any other deadline; the result is then nil although
// nothing was confirmed. A shorter context of the caller ends the wait.
func TestDrainRoundTripIsBounded(t *testing.T) {
	t.Run("no deadline", func(t *testing.T) {
		srv := startServer(t)
		c := dialT(t, srv, WithRequestTimeout(0))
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
	t.Run("caller deadline", func(t *testing.T) {
		srv := startServer(t)
		c := dialT(t, srv)
		_, release := srv.Hold("ping")
		defer release()
		err := c.Shutdown(shortCtx(t, 100*time.Millisecond))
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
	})
}

// Admission is one step: once the gate is closed and the work found done,
// nothing more is admitted, however the two race.
func TestTrackerGateAtomic(t *testing.T) {
	for round := 0; round < 2000; round++ {
		var tr tracker
		var wg sync.WaitGroup
		var admitted atomic.Int64
		start := make(chan struct{})
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				for tr.tryAdd() {
					admitted.Add(1)
					tr.done()
					runtime.Gosched()
				}
			}()
		}
		close(start)
		runtime.Gosched()
		tr.closeGate()
		for !tr.idle() {
			runtime.Gosched()
		}
		// Idle and closed: it must stay idle.
		for i := 0; i < 100; i++ {
			if !tr.idle() {
				t.Fatalf("round %d: work admitted after the gate was closed and the tracker idle", round)
			}
		}
		wg.Wait()
		if !tr.idle() {
			t.Fatalf("round %d: not idle", round)
		}
	}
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
			srv := startServer(t)
			var armed atomic.Bool
			at, resume := make(chan struct{}, 1), make(chan struct{})
			unblock := sync.OnceFunc(func() { close(resume) })
			c := dialT(t, srv, withHooks(testHooks{registering: func() {
				if armed.CompareAndSwap(true, false) {
					at <- struct{}{}
					<-resume
				}
			}}))
			defer unblock()
			other := dialT(t, srv)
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
	}
}

// Conn.Subscribe is one operation for Shutdown too: the drain does not
// close the connection between its two steps.
func TestShutdownWaitsForConnSubscribe(t *testing.T) {
	srv := startServer(t)
	at, resume := make(chan struct{}, 1), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	c := dialT(t, srv, withHooks(testHooks{subscriberMade: func() {
		at <- struct{}{}
		<-resume
	}}))
	defer unblock()
	other := dialT(t, srv)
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
}

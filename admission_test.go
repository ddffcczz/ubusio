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
	for round := range rounds {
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
		for range 4 {
			caller := dialT(t, srv)
			for range 4 {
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

// Admission is one step: once the gate is closed and the work found done,
// nothing more is admitted, however the two race.
func TestTrackerGateAtomic(t *testing.T) {
	for round := range 2000 {
		var tr tracker
		var wg sync.WaitGroup
		var admitted atomic.Int64
		start := make(chan struct{})
		for range 4 {
			wg.Go(func() {
				<-start
				for tr.tryAdd() {
					admitted.Add(1)
					tr.done()
					runtime.Gosched()
				}
			})
		}
		close(start)
		runtime.Gosched()
		tr.closeGate()
		for !tr.idle() {
			runtime.Gosched()
		}
		// Idle and closed: it must stay idle.
		for range 100 {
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

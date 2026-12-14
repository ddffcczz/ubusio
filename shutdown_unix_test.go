//go:build unix

package ubusio

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// A restore stuck in ubusd does not make Shutdown ignore its context.
func TestShutdownDeadlineWithHungRestore(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv, WithReconnect(func(int) time.Duration { return 100 * time.Millisecond }))
	other := dialT(t, srv)
	_, started, _ := heldObject(t, c, "svc")
	if _, err := c.Monitor(ctx, func(MonitorEvent) {}); err != nil {
		t.Fatal(err)
	}
	go other.Call(ctx, "svc", "m", nil)
	await(t, started, "handler")
	srv = restart(t, srv)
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
}

// Results are per caller: the one whose context ended gets its error,
// the other ErrShutdownAborted; later calls get nil.
func TestShutdownResultsPerCaller(t *testing.T) {
	for _, longFirst := range []bool{false, true} {
		srv := startServer(t)
		ctx := ctxT(t)
		c := dialT(t, srv)
		other := dialT(t, srv)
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
}

func TestCloseDuringShutdown(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv)
	other := dialT(t, srv)
	_, started, _ := heldObject(t, c, "svc")
	go other.Call(ctx, "svc", "m", nil)
	await(t, started, "handler")
	res := shutdownAsync(c, ctx)
	waitFor(t, func() bool { return draining(c) })
	within(t, quick, "Close", func() { c.Close() })
	if err := recvErr(t, res, "Shutdown"); !errors.Is(err, ErrShutdownAborted) {
		t.Fatalf("got %v", err)
	}
}

type ctxName struct{}

// A caller whose own context ended returns that, even if it learns of
// another caller's force at the same moment.
func TestShutdownOwnContextWinsOverForce(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	loser, cancelLoser := context.WithCancel(context.WithValue(ctx, ctxName{}, "loser"))
	defer cancelLoser()
	c := dialT(t, srv, withHooks(testHooks{beforeResult: func(ctx context.Context) {
		if ctx.Value(ctxName{}) == "loser" {
			cancelLoser() // expires after the forced close woke it
		}
	}}))
	other := dialT(t, srv)
	_, started, _ := heldObject(t, c, "svc")
	go other.Call(ctx, "svc", "m", nil)
	await(t, started, "handler")
	res := shutdownAsync(c, loser)
	waitFor(t, func() bool { return draining(c) })
	c.Close()
	if err := recvErr(t, res, "Shutdown"); !errors.Is(err, context.Canceled) || errors.Is(err, ErrShutdownAborted) {
		t.Fatalf("got %v", err)
	}
}

// A drain that completed wins over a context that ends afterwards.
func TestShutdownGracefulWinsOverLateExpiry(t *testing.T) {
	srv := startServer(t)
	sctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var c *Conn
	c = dialT(t, srv, withHooks(testHooks{beforeResult: func(context.Context) {
		<-c.torn
		cancel()
	}}))
	if err := c.Shutdown(sctx); err != nil {
		t.Fatalf("got %v", err)
	}
	if err := c.Shutdown(ctxT(t)); err != nil {
		t.Fatalf("after graceful completion: %v", err)
	}
}

// A handler of one connection may shut down another one.
func TestShutdownOtherConnFromHandler(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	a, b := dialT(t, srv), dialT(t, srv)
	caller := dialT(t, srv)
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
}

// With the daemon unavailable, only the reconnect loop dials, and
// nothing dials once Shutdown has started; waiting requests fail.
func TestNoDialsAfterShutdown(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv, WithReconnect(func(int) time.Duration { return 20 * time.Millisecond }))
	srv = refusingServer(t, srv)
	waitFor(t, func() bool { return c.ID() == 0 && srv.DialCount() >= 2 })
	pending := make(chan error, 1)
	go func() { _, err := c.Lookup(ctx, "x"); pending <- err }()
	before, start := srv.DialCount(), time.Now()
	time.Sleep(200 * time.Millisecond)
	// The waiting request does not make the dialing faster: one attempt
	// per backoff period (16ms with the largest jitter) at most, however
	// long a loaded machine slept.
	n := srv.DialCount() - before
	if most := int(time.Since(start)/(16*time.Millisecond)) + 2; n > most {
		t.Fatalf("%d dials in %v with a 20ms backoff", n, time.Since(start))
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
}

// The link lost while draining is not re-established; calls of handlers
// then fail at once.
func TestNoReconnectWhileDraining(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv, WithReconnect(func(int) time.Duration { return 5 * time.Millisecond }))
	other := dialT(t, srv)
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
}

// While draining the connection keeps working for what already runs:
// handlers call out and reply, requests in flight complete, external
// calls and registrations are refused, and the transport closes last.
func TestDrainingKeepsTransport(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv)
	other := dialT(t, srv)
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
}

// A session restored while Shutdown starts is not installed.
func TestShutdownBeforeInstall(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	var armed atomic.Bool
	var installed atomic.Int32
	res := make(chan error, 1)
	var c *Conn
	c = dialT(t, srv, WithReconnect(func(int) time.Duration { return 50 * time.Millisecond }),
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
	srv = restart(t, srv)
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
	dialT(t, srv).Send(ctx, "ev.x", nil)
	time.Sleep(50 * time.Millisecond)
	if delivered.Load() != before {
		t.Fatal("deliveries after Shutdown")
	}
}

// Every late request is answered, however many arrive, before Shutdown
// returns.
func TestLateInvokesAllAnswered(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv)
	peer := newRawPeer(t, srv)
	obj, started, release := heldObject(t, c, "svc")
	body := rawAttrs(nil).u32(attrObjID, obj.ID()).str(attrMethod, "m").raw(attrData, nil)
	peer.send(msgInvoke, 1, obj.ID(), body)
	await(t, started, "handler")
	res := shutdownAsync(c, ctx)
	waitFor(t, func() bool { return draining(c) })
	// Let the refusals pile up behind a write in progress.
	wlock := c.sessionNow().wlock
	wlock <- struct{}{}
	const n = 100
	for i := 0; i < n; i++ {
		peer.send(msgInvoke, uint16(100+i), obj.ID(), body)
	}
	time.Sleep(300 * time.Millisecond)
	<-wlock
	got := map[uint16]bool{}
	for len(got) < n {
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
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv)
	pub := dialT(t, srv)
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
}

// A registration in flight when Shutdown starts is waited for and
// completes.
func TestShutdownWaitsForRegistrationInFlight(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv)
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
}

// A call admitted before Shutdown completes, also between its lookup and
// its invocation.
func TestShutdownWaitsForCallBetweenRequests(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	at, proceed := make(chan struct{}), make(chan struct{})
	c := dialT(t, srv, withHooks(testHooks{afterLookup: func() {
		close(at)
		<-proceed
	}}))
	other := dialT(t, srv)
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

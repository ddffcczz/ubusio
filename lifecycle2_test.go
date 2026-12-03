//go:build unix

package ubusio

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ddffcczz/ubusio/internal/fakeubusd"
)

// withHooks installs test hooks.
func withHooks(h testHooks) Option { return func(o *options) { o.hooks = h } }

// quick is the upper bound for things that must not wait for anything.
const quick = 3 * time.Second

func draining(c *Conn) bool { return c.draining() }

func await(t testing.TB, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not happen", what)
	}
}

func recvErr(t testing.TB, ch <-chan error, what string) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not return", what)
		return nil
	}
}

// heldObject publishes an object whose method "m" blocks until release
// is closed; started receives once per invocation.
func heldObject(t testing.TB, c *Conn, path string) (obj *Object, started chan struct{}, release func()) {
	t.Helper()
	started = make(chan struct{}, 64)
	ch := make(chan struct{})
	var released atomic.Bool
	release = func() {
		if !released.Swap(true) {
			close(ch)
		}
	}
	t.Cleanup(release)
	obj, err := c.AddObject(ctxT(t), path, []Method{{Name: "m", Handler: func(context.Context, *Request) error {
		started <- struct{}{}
		<-ch
		return nil
	}}})
	if err != nil {
		t.Fatal(err)
	}
	return obj, started, release
}

func shutdownAsync(c *Conn, ctx context.Context) chan error {
	ch := make(chan error, 1)
	go func() { ch <- c.Shutdown(ctx) }()
	return ch
}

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

// refusingServer restarts srv as a daemon that accepts and drops every
// connection.
func refusingServer(t *testing.T, srv *fakeubusd.Server) *fakeubusd.Server {
	t.Helper()
	n := restart(t, srv)
	n.SetRefuse(true)
	return n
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

// The removal that follows an ambiguous monitor registration cannot take
// away the retry.
func TestMonitorRetryAfterAmbiguousAdd(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	for i := 0; i < 30; i++ {
		c := dialT(t, srv)
		_, release := srv.Hold("add")
		short, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
		_, err := c.Monitor(short, func(MonitorEvent) {})
		cancel()
		release()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("first: %v", err)
		}
		if _, err := c.Monitor(ctx, func(MonitorEvent) {}); err != nil {
			t.Fatalf("retry: %v", err)
		}
		// Anything sent earlier has been handled once this returns.
		c.Lookup(ctx, "nothing")
		time.Sleep(2 * time.Millisecond)
		if n := srv.MonitorCount(); n != 1 {
			t.Fatalf("run %d: %d monitors after the retry", i, n)
		}
		c.Close()
		waitFor(t, func() bool { return srv.MonitorCount() == 0 })
	}
}

// A subscriber closed after its next job was taken does not run the
// handler.
func TestSubscriberCloseAfterTake(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	var sub atomic.Pointer[Subscriber]
	closed := make(chan struct{})
	c := dialT(t, srv, withHooks(testHooks{afterTake: func() {
		if s := sub.Swap(nil); s != nil {
			s.Close()
			close(closed)
		}
	}}))
	pub := dialT(t, srv)
	obj, err := pub.AddObject(ctx, "pub", nil)
	if err != nil {
		t.Fatal(err)
	}
	var runs atomic.Int32
	s, err := c.Subscribe(ctx, "pub", func(context.Context, *Request) error { runs.Add(1); return nil })
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, obj.HasSubscribers)
	sub.Store(s)
	if err := obj.Notify(ctx, "n", nil); err != nil {
		t.Fatal(err)
	}
	await(t, closed, "close after take")
	waitFor(t, func() bool { return c.Stats().BufferedBytes == 0 })
	if runs.Load() != 0 {
		t.Fatal("handler ran after Close returned")
	}
}

// blockWrites fills the socket of c to a daemon that stopped reading, so
// that writes block.
func blockWrites(t *testing.T, srv *fakeubusd.Server, c *Conn) (resume func(), done <-chan error) {
	t.Helper()
	resume = srv.PauseRead()
	t.Cleanup(resume)
	errs := make(chan error, 4)
	big := map[string]any{"s": strings.Repeat("x", 900<<10)}
	ctx := ctxT(t)
	for i := 0; i < 4; i++ {
		go func() { errs <- c.Send(ctx, "big", big) }()
	}
	waitFor(t, func() bool { return len(c.sessionNow().wlock) == 1 })
	time.Sleep(100 * time.Millisecond)
	return resume, errs
}

func (c *Conn) sessionNow() *session {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sess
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

// silentServer accepts connections and never greets them.
func silentServer(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "ubusiosilent")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	path := filepath.Join(dir, "s")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	var conns []net.Conn
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			conns = append(conns, nc)
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		<-done
		for _, nc := range conns {
			nc.Close()
		}
	})
	return path
}

// Close and Shutdown interrupt blocked socket I/O: a read waiting for a
// reply, a write to a peer that does not read, a handshake.
func TestCloseInterruptsBlockedIO(t *testing.T) {
	ctx := ctxT(t)
	t.Run("read", func(t *testing.T) {
		srv := startServer(t)
		c := dialT(t, srv)
		seen, release := srv.Hold("send")
		defer release()
		res := make(chan error, 1)
		go func() { res <- c.Send(ctx, "x", nil) }()
		await(t, seen, "request")
		within(t, quick, "Close", func() { c.Close() })
		if err := recvErr(t, res, "request"); !errors.Is(err, ErrClosed) {
			t.Fatal(err)
		}
		expectNoLeakedGoroutines(t)
	})
	t.Run("write", func(t *testing.T) {
		srv := startServer(t)
		c := dialT(t, srv, WithWriteTimeout(0))
		resume, errs := blockWrites(t, srv, c)
		defer resume()
		within(t, quick, "Close", func() { c.Close() })
		succeeded := 0
		for i := 0; i < 4; i++ {
			switch err := recvErr(t, errChan(errs), "writer"); {
			case err == nil:
				succeeded++
			case !errors.Is(err, ErrClosed):
				t.Error(err)
			}
		}
		// The daemon was already waiting for one message when it paused.
		if succeeded > 1 {
			t.Fatalf("%d writes succeeded", succeeded)
		}
		expectNoLeakedGoroutines(t)
	})
	for _, how := range []string{"Close", "Shutdown"} {
		t.Run("handshake/"+how, func(t *testing.T) {
			c, err := Dial(ctx, WithSocketPath(silentServer(t)), WithLazyConnect(), WithRequestTimeout(0))
			if err != nil {
				t.Fatal(err)
			}
			res := make(chan error, 1)
			go func() { _, err := c.Lookup(context.Background(), "x"); res <- err }()
			waitFor(t, func() bool {
				c.mu.Lock()
				defer c.mu.Unlock()
				return c.link == linkConnecting
			})
			within(t, quick, how, func() {
				if how == "Close" {
					c.Close()
				} else if err := c.Shutdown(ctx); err != nil {
					t.Error(err)
				}
			})
			if err := recvErr(t, res, "waiting request"); !errors.Is(err, ErrClosed) && !errors.Is(err, ErrShuttingDown) {
				t.Fatal(err)
			}
			c.Close()
			expectNoLeakedGoroutines(t)
		})
	}
}

func errChan(c <-chan error) chan error {
	out := make(chan error, 1)
	go func() { out <- <-c }()
	return out
}

// Close and Shutdown do not wait for the registration or monitor locks,
// and never do I/O under the connection mutex.
func TestCloseDoesNotWaitForRegistrationLocks(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv)
	if _, err := c.Monitor(ctx, func(MonitorEvent) {}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Listen(ctx, func(Event) {}, "x"); err != nil {
		t.Fatal(err)
	}
	if err := c.regSem.Lock(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.monOp.Lock(ctx); err != nil {
		t.Fatal(err)
	}
	sctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	within(t, quick, "Shutdown", func() {
		if err := c.Shutdown(sctx); !errors.Is(err, context.DeadlineExceeded) && err != nil {
			t.Error(err)
		}
	})
	within(t, quick, "Close", func() { c.Close() })
	c.monOp.Unlock()
	c.regSem.Unlock()
}

// Nothing of an old session reaches the new one, even when ubusd reuses
// object ids and sequence numbers.
func TestNothingCrossesSessions(t *testing.T) {
	dir, err := os.MkdirTemp("", "ubusiotwo")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	path := filepath.Join(dir, "s")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	const objID = 5000
	type conn struct {
		nc   net.Conn
		msgs chan header
	}
	conns := make(chan conn, 4)
	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			nc.Write(frameOf(msgHello, 0, 9, func(*msgBuilder) {}))
			cn := conn{nc, make(chan header, 64)}
			conns <- cn
			go func() {
				var hb [frameHeaderLen]byte
				for {
					h, _, err := readFrame(nc, hb[:], 1<<20)
					if err != nil {
						close(cn.msgs)
						return
					}
					if h.typ == msgAddObject { // always the same id
						nc.Write(frameOf(msgData, h.seq, 0, func(m *msgBuilder) { m.u32(attrObjID, objID) }))
						nc.Write(frameOf(msgStatus, h.seq, 0, func(m *msgBuilder) { m.u32(attrStatus, 0) }))
						continue
					}
					cn.msgs <- h
				}
			}()
		}
	}()
	ctx := ctxT(t)
	accepted := make(chan conn, 1)
	go func() { accepted <- <-conns }()
	c, err := Dial(ctx, WithSocketPath(path), WithReconnect(func(int) time.Duration { return 10 * time.Millisecond }))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	first := <-accepted
	held := make(chan *Request, 2)
	if _, err := c.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(_ context.Context, r *Request) error {
		r.Defer()
		held <- r
		return nil
	}}}); err != nil {
		t.Fatal(err)
	}
	invoke := func(cn conn, seq uint16) {
		cn.nc.Write(frameOf(msgInvoke, seq, 77, func(m *msgBuilder) {
			m.u32(attrObjID, objID)
			m.str(attrMethod, "m")
			m.nested(attrData, func(b []byte) ([]byte, error) { return b, nil })
		}))
	}
	invoke(first, 7)
	old := <-held
	pending := make(chan error, 1)
	go func() { _, err := c.CallID(ctx, 12345, "m", nil); pending <- err }()
	req := <-first.msgs
	first.nc.Close()
	second := <-conns
	if err := recvErr(t, pending, "request of the old session"); !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("got %v", err)
	}
	waitFor(t, func() bool { return c.ID() != 0 })
	// The daemon reuses the sequence number of the lost request.
	second.nc.Write(frameOf(msgStatus, req.seq, 12345, func(m *msgBuilder) { m.u32(attrStatus, 0) }))
	// The old handler completes: nothing may appear on the new session.
	if err := old.Reply(map[string]any{"x": int32(1)}); err == nil {
		t.Fatal("reply of the old session succeeded")
	}
	if err := old.Complete(nil); err == nil {
		t.Fatal("completion of the old session succeeded")
	}
	select {
	case h := <-second.msgs:
		t.Fatalf("message on the new session: type %d seq %d", h.typ, h.seq)
	case <-time.After(100 * time.Millisecond):
	}
	// Same object id, new session: the new request is served on it.
	invoke(second, 7)
	r := <-held
	if err := r.Complete(nil); err != nil {
		t.Fatal(err)
	}
	if h := <-second.msgs; h.typ != msgStatus || h.seq != 7 {
		t.Fatalf("%+v", h)
	}
}

// Every owed reply that is not written is counted exactly once, whether
// it overflowed the queue or was discarded when the session or the
// connection ended.
func TestDroppedRepliesExact(t *testing.T) {
	for _, end := range []string{"close", "session lost"} {
		t.Run(end, func(t *testing.T) {
			srv := startServer(t)
			c := dialT(t, srv)
			s := c.sessionNow()
			s.wlock <- struct{}{} // the writer cannot write
			f := c.statusFrame(1, 2000, 3000, StatusNotFound)
			s.sendReply(f)
			waitFor(t, func() bool {
				s.out.mu.Lock()
				defer s.out.mu.Unlock()
				return s.out.frames == 0 // taken by the writer
			})
			for i := 0; i < outboxLimit+44; i++ {
				s.sendReply(f)
			}
			if got := c.Stats().DroppedReplies; got != 44 {
				t.Fatalf("overflow: %d", got)
			}
			if end == "close" {
				within(t, quick, "Close", func() { c.Close() })
			} else {
				s.close(ErrConnectionLost)
			}
			// Overflow, the queued ones and the one being written.
			const want = 44 + outboxLimit + 1
			waitFor(t, func() bool { return c.Stats().DroppedReplies >= want })
			s.sendReply(f) // after the end
			c.Close()
			if got := c.Stats().DroppedReplies; got != want+1 {
				t.Fatalf("total %d, want %d", got, want+1)
			}
			c.worker.work.mu.Lock()
			defer c.worker.work.mu.Unlock()
			if c.worker.work.n != 0 {
				t.Fatalf("%d units of work left", c.worker.work.n)
			}
		})
	}
}

// A reply that is written is not counted, and an overload refusal counts
// as OverloadedCalls only unless its reply is lost.
func TestOverloadIsNotADroppedReply(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv, WithHandlerWorkers(1, 1))
	other := dialT(t, srv)
	obj, started, release := heldObject(t, c, "svc")
	id := obj.ID()
	go other.CallID(ctx, id, "m", nil)
	await(t, started, "handler")
	go other.CallID(ctx, id, "m", nil) // fills the queue
	waitFor(t, func() bool { return len(c.worker.jobs) == 1 })
	if _, err := other.CallID(ctx, id, "m", nil); !errors.Is(err, StatusNoMemory) {
		t.Fatalf("got %v", err)
	}
	st := c.Stats()
	if st.OverloadedCalls != 1 || st.DroppedReplies != 0 {
		t.Fatalf("%+v", st)
	}
	release()
}

// A descriptor handed to the caller's code is never closed by the
// library afterwards: not on Close and not when the session is lost.
func TestFDOwnershipTransferred(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	server, client := dialT(t, srv), dialT(t, srv)
	replyR, replyW := pipeT(t)
	taken := make(chan *os.File, 1)
	if _, err := server.AddObject(ctx, "fd", []Method{{Name: "m", Handler: func(_ context.Context, r *Request) error {
		taken <- r.TakeFD()
		return r.SetReplyFD(replyW)
	}}}); err != nil {
		t.Fatal(err)
	}
	argR, argW := pipeT(t)
	_, got, err := client.CallFD(ctx, "fd", "m", nil, argW)
	if err != nil || got == nil {
		t.Fatal(got, err)
	}
	defer got.Close()
	held := <-taken
	defer held.Close()
	restart(t, srv) // both sessions are lost
	client.Close()
	server.Close()
	for name, p := range map[string][2]*os.File{"CallFD": {replyR, got}, "TakeFD": {argR, held}} {
		if _, err := p[1].WriteString("x"); err != nil {
			t.Fatalf("%s: the library closed a descriptor it handed over: %v", name, err)
		}
		p[0].SetReadDeadline(time.Now().Add(quick))
		if _, err := p[0].Read(make([]byte, 1)); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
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

// A descriptor that arrived together with lost ancillary data is closed,
// not returned.
func TestFDLostClosesReceivedFile(t *testing.T) {
	r, w := pipeT(t)
	d, err := dupFile(w)
	if err != nil {
		t.Fatal(err)
	}
	x := &fdExchange{recv: d, lost: true}
	if f, err := x.result(nil); f != nil || !errors.Is(err, ErrFDLost) {
		t.Fatal(f, err)
	}
	closedProbe(t, r, w)
}

// A session lost while Dial still holds the reconnector's token is
// reconnected without waiting for a request.
func TestLossDuringDialReconnects(t *testing.T) {
	srv := startServer(t)
	hooks := withHooks(testHooks{dialed: func(c *Conn) {
		s := c.sessionNow()
		s.nc.Close()
		<-s.readerDone
	}})
	c, err := Dial(ctxT(t), WithSocketPath(srv.Path()), hooks,
		WithReconnect(ExponentialBackoff(time.Millisecond, time.Millisecond)))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	waitFor(t, func() bool {
		s, _ := c.liveSession()
		return s != nil
	})
}

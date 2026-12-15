package ubusio

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ddffcczz/ubusio/internal/fakeubusd"
)

func restart(t *testing.T, srv *fakeubusd.Server) *fakeubusd.Server {
	t.Helper()
	path := srv.Path()
	srv.Close()
	n, err := fakeubusd.Listen(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Close)
	return n
}

const fastBackoffMax = 50 * time.Millisecond

func fastBackoff() Option {
	return WithReconnect(ExponentialBackoff(5*time.Millisecond, fastBackoffMax))
}

func TestReconnectRestoresEverything(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		ctx := ctxT(t)

		reconnected := make(chan error, 4)
		disconnected := make(chan error, 4)
		var calls atomic.Int32
		block := make(chan struct{})

		a := dialPipeT(t, n, fastBackoff(),
			OnReconnect(func(c *Conn, err error) { reconnected <- err }),
			OnDisconnect(func(c *Conn, err error) { disconnected <- err }))
		b := dialPipeT(t, n, fastBackoff())

		// a publishes an object, listens for events and subscribes to b.
		obj, err := a.AddObject(ctx, "svc.a", []Method{
			{Name: "ping", Handler: func(ctx context.Context, r *Request) error {
				return r.Reply(map[string]any{"pong": true})
			}},
			{Name: "slow", Handler: func(ctx context.Context, r *Request) error {
				calls.Add(1)
				<-block
				return nil
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		oldID := obj.ID()
		events := make(chan string, 16)
		if _, err := a.Listen(ctx, func(ev Event) { events <- ev.Type }, "ev.*"); err != nil {
			t.Fatal(err)
		}
		bobj, err := b.AddObject(ctx, "svc.b", nil)
		if err != nil {
			t.Fatal(err)
		}
		notes := make(chan string, 16)
		sub, err := a.NewSubscriber(ctx, func(ctx context.Context, r *Request) error { notes <- r.Method; return nil })
		if err != nil {
			t.Fatal(err)
		}
		if err := sub.Subscribe(ctx, "svc.b"); err != nil {
			t.Fatal(err)
		}
		requireSettled(t, bobj.HasSubscribers, "subscriber did not attach to svc.b")
		if _, err := b.Call(ctx, "svc.a", "ping", nil); err != nil {
			t.Fatal(err)
		}

		// A call in flight when ubusd dies fails and is not retried.
		inflight := make(chan error, 1)
		go func() { _, err := b.Call(ctx, "svc.a", "slow", nil); inflight <- err }()
		requireSettled(t, func() bool { return calls.Load() == 1 }, "in-flight call did not reach its handler")

		srv = n.restart()
		if err := <-inflight; !errors.Is(err, ErrConnectionLost) {
			t.Fatalf("in-flight call: %v", err)
		}
		close(block)
		<-disconnected
		if err := <-reconnected; err != nil {
			t.Fatalf("restore: %v", err)
		}

		// Object re-registered under a new id and reachable by path (the
		// stale cached id in b was dropped).
		time.Sleep(fastBackoffMax)
		requireSettled(t, func() bool { return srv.HasPath("svc.a") && srv.HasPath("svc.b") }, "objects not registered again at the new ubusd")
		if obj.ID() == oldID || obj.ID() == 0 {
			t.Fatalf("object id not renewed: %d", obj.ID())
		}
		r, err := b.Call(ctx, "svc.a", "ping", nil)
		if p, _ := r.Bool("pong"); err != nil || !p {
			t.Fatalf("call after reconnect: %v %v", r, err)
		}
		if calls.Load() != 1 {
			t.Fatalf("slow handler ran %d times", calls.Load())
		}

		// Event pattern re-registered.
		if err := b.Send(ctx, "ev.x", nil); err != nil {
			t.Fatal(err)
		}
		select {
		case typ := <-events:
			if typ != "ev.x" {
				t.Fatal(typ)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("event not delivered after reconnect")
		}

		// Path subscription re-established (b's object was re-registered
		// by b's own reconnect).
		requireSettled(t, bobj.HasSubscribers, "subscription to svc.b not restored")
		if err := bobj.Notify(ctx, "hello", nil); err != nil {
			t.Fatal(err)
		}
		select {
		case m := <-notes:
			if m != "hello" {
				t.Fatal(m)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("notification not delivered after reconnect")
		}
	})
}

func TestRequestsWaitForReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		c := dialPipeT(t, n, fastBackoff())
		n.stopServer()
		requireSettled(t, func() bool { return c.ID() == 0 }, "connection did not notice the loss of ubusd")

		done := make(chan error, 1)
		go func() {
			_, err := c.Objects(ctxT(t), "")
			done <- err
		}()
		time.Sleep(50 * time.Millisecond)
		n.startServer()
		if err := <-done; err != nil {
			t.Fatal(err)
		}

		// Without a server, requests end with their context.
		n.stopServer()
		requireSettled(t, func() bool { return c.ID() == 0 }, "connection did not notice the loss of ubusd")
		short, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		if _, err := c.Objects(short, ""); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v", err)
		}
		// Close interrupts the reconnect loop promptly.
		start := time.Now()
		c.Close()
		if time.Since(start) > 2*time.Second {
			t.Fatal("close blocked")
		}
	})
}

func TestLazyConnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		n.stopServer()

		reconnected := make(chan struct{}, 1)
		c, err := Dial(ctxT(t), withDial(n.dial), WithLazyConnect(),
			OnReconnect(func(*Conn, error) { reconnected <- struct{}{} }))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		if c.ID() != 0 {
			t.Fatal("connected too early")
		}
		if _, err := c.Objects(ctxT(t), ""); err == nil {
			t.Fatal("request without server succeeded")
		}

		srv1 := n.startServer()
		ctx := ctxT(t)
		obj, err := c.AddObject(ctx, "lazy", []Method{{Name: "m", Handler: func(context.Context, *Request) error { return nil }}})
		if err != nil {
			t.Fatal(err)
		}
		if c.ID() == 0 || !srv1.HasPath("lazy") {
			t.Fatal("not connected")
		}

		// After a loss the next request reconnects and restores the object.
		srv2 := n.restart()
		requireSettled(t, func() bool { return c.ID() == 0 }, "connection did not notice the loss of ubusd")
		if srv2.HasPath("lazy") {
			t.Fatal("restored without a request")
		}
		if _, err := c.Objects(ctx, ""); err != nil {
			t.Fatal(err)
		}
		<-reconnected
		if !srv2.HasPath("lazy") || obj.ID() == 0 {
			t.Fatal("object not restored")
		}
	})
}

func TestRemoveWhileDisconnected(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		c := dialPipeT(t, n, fastBackoff())
		ctx := ctxT(t)
		obj, err := c.AddObject(ctx, "gone", nil)
		if err != nil {
			t.Fatal(err)
		}
		l, err := c.Listen(ctx, func(Event) {}, "x")
		if err != nil {
			t.Fatal(err)
		}
		n.stopServer()
		requireSettled(t, func() bool { return c.ID() == 0 }, "connection did not notice the loss of ubusd")
		if err := obj.Remove(ctx); err != nil {
			t.Fatal(err)
		}
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		srv := n.startServer()
		time.Sleep(fastBackoffMax)
		requireSettled(t, func() bool { return c.ID() != 0 }, "connection did not come back")
		if srv.HasPath("gone") || srv.PatternCount() != 0 {
			t.Fatal("removed registrations were restored")
		}
	})
}

func TestReconnectRestoreConflict(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		errs := make(chan error, 2)
		a := dialPipeT(t, n, fastBackoff(), OnReconnect(func(c *Conn, err error) { errs <- err }))
		ctx := ctxT(t)
		if _, err := a.AddObject(ctx, "taken", nil); err != nil {
			t.Fatal(err)
		}
		n.restart()
		// Another client grabs the path before a reconnects... or not; both
		// outcomes are valid, but a failed restore must be reported.
		other := dialPipeT(t, n)
		_, otherErr := other.AddObject(ctx, "taken", nil)
		err := <-errs
		if otherErr == nil && !errors.Is(err, StatusInvalidArgument) {
			t.Fatalf("conflict not reported: %v", err)
		}
		if otherErr != nil && err != nil {
			t.Fatalf("unexpected restore error: %v", err)
		}
	})
}

func TestExponentialBackoff(t *testing.T) {
	b := ExponentialBackoff(10*time.Millisecond, 100*time.Millisecond)
	for i, max := range []time.Duration{10, 20, 40, 80, 100, 100} {
		d := b(i + 1)
		max *= time.Millisecond
		if d > max || d < max*8/10 {
			t.Fatalf("attempt %d: %v (max %v)", i+1, d, max)
		}
	}
	if d := ExponentialBackoff(0, 0)(1); d <= 0 {
		t.Fatal(d)
	}
}

func TestReconnectLoopSurvivesRepeatedLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		c := dialPipeT(t, n, fastBackoff())
		ctx := ctxT(t)
		if _, err := c.AddObject(ctx, "persist", nil); err != nil {
			t.Fatal(err)
		}
		// A pure server makes no requests: only the background loop can
		// bring it back, every time.
		for range 5 {
			n.stopServer()
			srv := n.startServer()
			time.Sleep(fastBackoffMax)
			requireSettled(t, func() bool { return srv.HasPath("persist") }, "object not registered again at the new ubusd")
		}
	})
}

func TestWithReconnectOptionSharedByConcurrentConns(t *testing.T) {
	option := WithReconnect(nil)
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			c := newConn([]Option{option, WithLazyConnect()})
			defer c.Close()
			if c.opts.reconnect == nil {
				t.Error("default backoff not set")
			}
		})
	}
	wg.Wait()
}

// A request that makes a lazy connection returns when its context ends,
// also while the restore of a monitor waits for ubusd; the attempt goes on
// without it and installs the session.
func TestLazyConnectCallerLeavesSlowRestore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		c := dialPipeT(t, n, WithLazyConnect())
		if _, err := c.Monitor(ctxT(t), func(MonitorEvent) {}); err != nil {
			t.Fatal(err)
		}
		n.stopServer()
		srv := n.startServer()
		synctest.Wait()
		if c.ID() != 0 {
			t.Fatal("connection did not notice the loss of ubusd")
		}
		srv.SetMonitorReplyDelay(time.Second)

		const deadline = 150 * time.Millisecond
		ctx, cancel := context.WithTimeout(t.Context(), deadline)
		defer cancel()
		start := time.Now()
		_, err := c.Lookup(ctx, "x")
		if d := time.Since(start); !errors.Is(err, context.DeadlineExceeded) || d > 3*deadline {
			t.Fatalf("got %v after %v", err, d)
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if c.ID() == 0 || srv.MonitorCount() != 1 {
			t.Fatalf("session not installed with the monitor: id %d, monitors %d", c.ID(), srv.MonitorCount())
		}
	})
}

// A session lost while Dial still holds the reconnector's token is
// reconnected without waiting for a request.
func TestLossDuringDialReconnects(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		hooks := withHooks(testHooks{dialed: func(c *Conn) {
			s := c.sessionNow()
			s.nc.Close()
			<-s.readerDone
		}})
		c := dialPipeT(t, n, hooks, WithReconnect(ExponentialBackoff(time.Millisecond, time.Millisecond)))
		time.Sleep(time.Millisecond)
		requireSettled(t, func() bool {
			s, _ := c.liveSession()
			return s != nil
		}, "connection lost during Dial was not reconnected")
	})
}

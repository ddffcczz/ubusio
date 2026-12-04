//go:build compat

// Lifecycle and descriptor passing against the real ubusd. These tests
// need only ubusd and the ubus CLI, no libubus peer.
package ubusio_test

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/ddffcczz/ubusio"
)

// TestCompatShutdownGraceful: a running handler calls out and replies to
// the CLI while draining; external calls are refused; a late call from
// the CLI gets an error; the object is gone afterwards.
func TestCompatShutdownGraceful(t *testing.T) {
	b := newBench(t, "")
	cx := ctx(t)
	dep, srv := b.dial(), b.dial()
	if _, err := dep.AddObject(cx, "compat.dep", []ubusio.Method{{Name: "get", Handler: func(_ context.Context, r *ubusio.Request) error {
		return r.Reply(map[string]any{"v": 42})
	}}}); err != nil {
		t.Fatal(err)
	}
	started, proceed := make(chan struct{}, 1), make(chan struct{})
	if _, err := srv.AddObject(cx, "compat.sd", []ubusio.Method{{Name: "slow", Handler: func(hctx context.Context, r *ubusio.Request) error {
		started <- struct{}{}
		<-proceed
		tab, err := srv.Call(hctx, "compat.dep", "get", nil)
		if err != nil {
			return err
		}
		return r.Reply(tab)
	}}}); err != nil {
		t.Fatal(err)
	}
	type res struct {
		out string
		err error
	}
	first := make(chan res, 1)
	go func() { out, err := b.cli("call", "compat.sd", "slow"); first <- res{out, err} }()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("handler not started")
	}
	done := make(chan error, 1)
	go func() { done <- srv.Shutdown(cx) }()
	eventually(t, func() bool {
		_, err := srv.Call(cx, "compat.dep", "get", nil)
		return errors.Is(err, ubusio.ErrShuttingDown)
	})
	if out, err := b.cli("call", "compat.sd", "slow"); err == nil {
		t.Fatalf("late call succeeded: %q", out)
	}
	close(proceed)
	r := <-first
	if r.err != nil || !strings.Contains(r.out, "42") {
		t.Fatalf("caller of the running handler: %q %v", r.out, r.err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		objs, err := dep.Objects(cx, "compat.sd")
		return err == nil && len(objs) == 0
	})
}

// TestCompatShutdownTimeout: a handler that does not finish; Shutdown
// returns its context error and the daemon drops the objects.
func TestCompatShutdownTimeout(t *testing.T) {
	b := newBench(t, "")
	cx := ctx(t)
	srv, other := b.dial(), b.dial()
	started := make(chan struct{}, 1)
	if _, err := srv.AddObject(cx, "compat.hung", []ubusio.Method{{Name: "m", Handler: func(hctx context.Context, r *ubusio.Request) error {
		started <- struct{}{}
		<-hctx.Done()
		return nil
	}}}); err != nil {
		t.Fatal(err)
	}
	go b.cli("call", "compat.hung", "m")
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("handler not started")
	}
	short, cancel := context.WithTimeout(cx, 200*time.Millisecond)
	defer cancel()
	if err := srv.Shutdown(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	eventually(t, func() bool {
		objs, err := other.Objects(cx, "compat.hung")
		return err == nil && len(objs) == 0
	})
}

// TestCompatCloseAndRestart: after ubusd restarts the connection restores
// its object and listener; Close then withdraws them.
func TestCompatCloseAndRestart(t *testing.T) {
	b := newBench(t, "")
	cx := ctx(t)
	srv := b.dial(ubusio.WithReconnect(ubusio.ExponentialBackoff(20*time.Millisecond, 200*time.Millisecond)))
	if _, err := srv.AddObject(cx, "compat.rs", []ubusio.Method{{Name: "ping", Handler: func(_ context.Context, r *ubusio.Request) error {
		return r.Reply(map[string]any{"pong": 1})
	}}}); err != nil {
		t.Fatal(err)
	}
	events := make(chan struct{}, 16)
	if _, err := srv.Listen(cx, func(ubusio.Event) { events <- struct{}{} }, "compat.rs.*"); err != nil {
		t.Fatal(err)
	}
	b.killUbusd()
	b.startUbusd()
	eventually(t, func() bool {
		out, err := b.cli("call", "compat.rs", "ping")
		return err == nil && strings.Contains(out, "pong")
	})
	if _, err := b.cli("send", "compat.rs.x", "{}"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-events:
	case <-time.After(5 * time.Second):
		t.Fatal("listener not restored")
	}
	srv.Close()
	eventually(t, func() bool {
		_, err := b.cli("call", "compat.rs", "ping")
		return err != nil
	})
}

// TestCompatFDGo passes descriptors between two Go connections through
// the real ubusd, in both directions.
func TestCompatFDGo(t *testing.T) {
	b := newBench(t, "")
	cx := ctx(t)
	srv, cl := b.dial(), b.dial()
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer pr.Close()
	defer pw.Close()
	if _, err := srv.AddObject(cx, "compat.fd", []ubusio.Method{
		{Name: "write", Handler: func(_ context.Context, r *ubusio.Request) error {
			f := r.TakeFD()
			if f == nil {
				return ubusio.StatusInvalidArgument
			}
			defer f.Close()
			_, err := f.WriteString("go-handler")
			return err
		}},
		{Name: "pipe", Handler: func(_ context.Context, r *ubusio.Request) error { return r.SetReplyFD(pr) }},
		{Name: "ignore", Handler: func(context.Context, *ubusio.Request) error { return nil }},
	}); err != nil {
		t.Fatal(err)
	}
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if _, fd, err := cl.CallFD(cx, "compat.fd", "write", nil, w); err != nil || fd != nil {
		t.Fatal(fd, err)
	}
	if _, _, err := cl.CallFD(cx, "compat.fd", "ignore", nil, w); err != nil {
		t.Fatal(err)
	}
	w.Close()
	r.SetReadDeadline(time.Now().Add(5 * time.Second))
	got, err := io.ReadAll(r) // EOF only if no copy of w is left open
	if err != nil || string(got) != "go-handler" {
		t.Fatalf("%q %v", got, err)
	}
	_, fd, err := cl.CallFD(cx, "compat.fd", "pipe", nil, nil)
	if err != nil || fd == nil {
		t.Fatal(fd, err)
	}
	defer fd.Close()
	pw.WriteString("back")
	buf := make([]byte, 4)
	fd.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadFull(fd, buf); err != nil || string(buf) != "back" {
		t.Fatalf("%q %v", buf, err)
	}
}

// TestCompatShutdownUnderLoad: while callers keep invoking, with calls
// queued and deferred, every call whose handler ran gets its answer.
func TestCompatShutdownUnderLoad(t *testing.T) {
	b := newBench(t, "")
	var answered int
	for round := 0; round < 25; round++ {
		cx := ctx(t)
		srv := b.dial(ubusio.WithHandlerWorkers(2, 1024))
		var ran sync.Map
		obj, err := srv.AddObject(cx, "compat.load", []ubusio.Method{{Name: "m", Handler: func(_ context.Context, r *ubusio.Request) error {
			id, _ := r.Args.Int("id")
			ran.Store(id, true)
			if id%3 == 0 {
				r.Defer()
				go func() { time.Sleep(time.Millisecond); r.Complete(nil) }()
			}
			return nil
		}}})
		if err != nil {
			t.Fatal(err)
		}
		id := obj.ID()
		all, abandon := context.WithCancel(cx)
		var next atomic.Int32
		var mu sync.Mutex
		results := map[int64]error{}
		stop := make(chan struct{})
		var wg sync.WaitGroup
		for i := 0; i < 3; i++ {
			caller := b.dial()
			for j := 0; j < 4; j++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for {
						select {
						case <-stop:
							return
						default:
						}
						n := next.Add(1)
						_, err := caller.CallID(all, id, "m", map[string]any{"id": n})
						mu.Lock()
						results[int64(n)] = err
						mu.Unlock()
						if err != nil {
							time.Sleep(time.Millisecond)
						}
					}
				}()
			}
		}
		time.Sleep(time.Duration(5+round%15) * time.Millisecond)
		if err := srv.Shutdown(cx); err != nil {
			t.Fatalf("round %d: Shutdown: %v", round, err)
		}
		close(stop)
		time.Sleep(500 * time.Millisecond)
		abandon()
		wg.Wait()
		for n, err := range results {
			if _, did := ran.Load(n); did {
				if err != nil {
					t.Fatalf("round %d: call %d ran but was not answered: %v", round, n, err)
				}
				answered++
			} else if err == nil {
				t.Fatalf("round %d: call %d answered without running", round, n)
			}
		}
	}
	t.Logf("%d admitted calls, all answered", answered)
}

// TestCompatSubscribeStalledUbusd: subscriptions given up or made
// concurrently while ubusd answers nothing (stopped by a signal), and the
// default request timeout against such a daemon.
func TestCompatSubscribeStalledUbusd(t *testing.T) {
	b := newBench(t, "")
	if b.ubusd == nil {
		t.Skip("needs a private ubusd started by the test (UBUSIO_UBUSD)")
	}
	cx := ctx(t)
	pub, c := b.dial(), b.dial()
	obj, err := pub.AddObject(cx, "compat.stall", nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := c.NewSubscriber(cx, func(context.Context, *ubusio.Request) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Watch(cx, "compat.stall.absent"); err != nil {
		t.Fatal(err)
	}
	signal := func(sig syscall.Signal) {
		if err := b.ubusd.Process.Signal(sig); err != nil {
			t.Fatal(err)
		}
	}
	defer b.ubusd.Process.Signal(syscall.SIGCONT)
	subscribers := func() int {
		res, err := obj.NotifyWait(cx, "n", nil)
		if err != nil {
			t.Fatal(err)
		}
		return len(res)
	}
	abandon := func(f func(context.Context) error) {
		t.Helper()
		short, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		start := time.Now()
		err := f(short)
		if d := time.Since(start); !errors.Is(err, context.DeadlineExceeded) || d > 2*time.Second {
			t.Fatalf("got %v after %v", err, d)
		}
	}
	later := func(f func(context.Context) error) <-chan error {
		res := make(chan error, 1)
		go func() { res <- f(cx) }()
		return res
	}
	for name, k := range map[string]struct{ sub, unsub func(context.Context) error }{
		"path": {
			func(cx context.Context) error { return s.Subscribe(cx, "compat.stall") },
			func(cx context.Context) error { return s.Unsubscribe(cx, "compat.stall") },
		},
		"id": {
			func(cx context.Context) error { return s.SubscribeID(cx, obj.ID()) },
			func(cx context.Context) error { return s.UnsubscribeID(cx, obj.ID()) },
		},
	} {
		// Given up: ubusd keeps nothing.
		signal(syscall.SIGSTOP)
		abandon(k.sub)
		signal(syscall.SIGCONT)
		eventually(t, func() bool { return subscribers() == 0 })
		// Given up and followed by another call: the removal of the
		// first does not take the second away.
		signal(syscall.SIGSTOP)
		abandon(k.sub)
		next := later(k.sub)
		time.Sleep(100 * time.Millisecond)
		signal(syscall.SIGCONT)
		if err := <-next; err != nil {
			t.Fatal(name, err)
		}
		time.Sleep(200 * time.Millisecond)
		if n := subscribers(); n != 1 {
			t.Fatalf("%s: %d subscribers", name, n)
		}
		if err := k.unsub(cx); err != nil {
			t.Fatal(name, err)
		}
		// Concurrent calls: neither succeeds before ubusd answers.
		signal(syscall.SIGSTOP)
		one, two := later(k.sub), later(k.sub)
		time.Sleep(200 * time.Millisecond)
		if len(one) != 0 || len(two) != 0 {
			t.Fatalf("%s: success without an answer", name)
		}
		signal(syscall.SIGCONT)
		for _, ch := range []<-chan error{one, two} {
			if err := <-ch; err != nil {
				t.Fatal(name, err)
			}
		}
		if n := subscribers(); n != 1 {
			t.Fatalf("%s: %d subscribers", name, n)
		}
		if err := k.unsub(cx); err != nil {
			t.Fatal(name, err)
		}
		eventually(t, func() bool { return subscribers() == 0 })
	}

	// By path and by id: one subscription at ubusd, kept until both are
	// removed.
	if err := s.SubscribeID(cx, obj.ID()); err != nil {
		t.Fatal(err)
	}
	if err := s.Subscribe(cx, "compat.stall"); err != nil {
		t.Fatal(err)
	}
	if n := subscribers(); n != 1 {
		t.Fatalf("both: %d subscribers", n)
	}
	if err := s.UnsubscribeID(cx, obj.ID()); err != nil {
		t.Fatal(err)
	}
	if n := subscribers(); n != 1 {
		t.Fatalf("path left: %d subscribers", n)
	}
	if err := s.Unsubscribe(cx, "compat.stall"); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return subscribers() == 0 })

	// The default request timeout bounds whole operations.
	const timeout = 500 * time.Millisecond
	d := b.dial(ubusio.WithRequestTimeout(timeout))
	ds, err := d.NewSubscriber(cx, func(context.Context, *ubusio.Request) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if err := ds.Watch(cx, "compat.stall.absent"); err != nil {
		t.Fatal(err)
	}
	signal(syscall.SIGSTOP)
	for name, f := range map[string]func(context.Context) error{
		"Subscribe": func(cx context.Context) error { return ds.Subscribe(cx, "compat.stall") },
		"AddObject": func(cx context.Context) error { _, err := d.AddObject(cx, "compat.stall.new", nil); return err },
	} {
		start := time.Now()
		err := f(context.Background())
		if el := time.Since(start); !errors.Is(err, context.DeadlineExceeded) || el < timeout || el > 3*timeout {
			t.Fatalf("%s: got %v after %v", name, err, el)
		}
	}
	signal(syscall.SIGCONT)
	eventually(t, func() bool { return subscribers() == 0 })
	eventually(t, func() bool {
		_, err := d.AddObject(cx, "compat.stall.new", nil)
		return err == nil
	})
}

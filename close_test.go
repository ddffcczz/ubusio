package ubusio

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
)

// After Close, what queued handlers held is released at once and
// nothing queued runs; the one running job returns its share when it
// ends. Nothing stays in the budget.
func TestConnCloseReleasesQueuedWork(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	server := dialT(t, srv, WithHandlerWorkers(1, 64))
	other := dialT(t, srv)
	block := make(chan struct{})
	var runs atomic.Int32
	big := strings.Repeat("x", 50<<10)
	if _, err := server.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(ctx context.Context, r *Request) error {
		runs.Add(1)
		<-block
		return nil
	}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := server.Listen(ctx, func(Event) { runs.Add(1); <-block }, "ev.*"); err != nil {
		t.Fatal(err)
	}
	if _, err := server.Monitor(ctx, func(MonitorEvent) { runs.Add(1); <-block }); err != nil {
		t.Fatal(err)
	}
	cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	for i := 0; i < 10; i++ {
		go other.Call(cctx, "svc", "m", map[string]any{"s": big})
	}
	for i := 0; i < 10; i++ {
		other.Send(ctx, "ev.x", map[string]any{"s": big})
	}
	settle()
	if server.Stats().BufferedBytes < 100<<10 {
		t.Fatalf("test setup: only %d bytes buffered", server.Stats().BufferedBytes)
	}
	ran := runs.Load()
	server.Close()
	// Everything but the job that is running right now is released.
	if got := server.Stats().BufferedBytes; got > 70<<10 {
		t.Fatalf("%d bytes still buffered after Close", got)
	}
	close(block)
	waitFor(t, func() bool { return server.Stats().BufferedBytes == 0 })
	time.Sleep(100 * time.Millisecond)
	if runs.Load() != ran {
		t.Fatalf("queued handlers ran after Close: %d -> %d", ran, runs.Load())
	}
	if server.budget.used.Load() != 0 {
		t.Fatal("budget not empty")
	}
}

// A closed receiver starts no new handler: queued items are discarded
// and their budget returned; the running handler finishes; Close does
// not wait for it.
func TestReceiverCloseContract(t *testing.T) {
	big := strings.Repeat("x", 20<<10)
	cases := []struct {
		name  string
		setup func(t *testing.T, c, other *Conn, started chan<- struct{}, block <-chan struct{}, runs *atomic.Int32) (closeFn func(), produce func())
	}{
		{"Listener", func(t *testing.T, c, other *Conn, started chan<- struct{}, block <-chan struct{}, runs *atomic.Int32) (func(), func()) {
			l, err := c.Listen(ctxT(t), func(Event) {
				if runs.Add(1) == 1 {
					started <- struct{}{}
				}
				<-block
			}, "ev.*")
			if err != nil {
				t.Fatal(err)
			}
			return func() { l.Close() }, func() { other.Send(ctxT(t), "ev.x", map[string]any{"s": big}) }
		}},
		{"Monitor", func(t *testing.T, c, other *Conn, started chan<- struct{}, block <-chan struct{}, runs *atomic.Int32) (func(), func()) {
			m, err := c.Monitor(ctxT(t), func(MonitorEvent) {
				if runs.Add(1) == 1 {
					started <- struct{}{}
				}
				<-block
			})
			if err != nil {
				t.Fatal(err)
			}
			return func() { m.Close() }, func() { other.Send(ctxT(t), "ev.x", map[string]any{"s": big}) }
		}},
		{"Subscriber", func(t *testing.T, c, other *Conn, started chan<- struct{}, block <-chan struct{}, runs *atomic.Int32) (func(), func()) {
			obj, err := other.AddObject(ctxT(t), "pub", nil)
			if err != nil {
				t.Fatal(err)
			}
			s, err := c.Subscribe(ctxT(t), "pub", func(ctx context.Context, r *Request) error {
				if runs.Add(1) == 1 {
					started <- struct{}{}
				}
				<-block
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			waitFor(t, obj.HasSubscribers)
			return func() { s.Close() }, func() { obj.Notify(ctxT(t), "n", blobmsg.Table{{Name: "s", Value: big}}) }
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := startServer(t)
			c := dialT(t, srv, WithHandlerWorkers(2, 64))
			other := dialT(t, srv)
			started := make(chan struct{}, 1)
			block := make(chan struct{})
			var runs atomic.Int32
			closeFn, produce := tc.setup(t, c, other, started, block, &runs)
			for i := 0; i < 8; i++ {
				produce()
			}
			<-started
			settle() // the rest is queued behind the blocked handler
			done := make(chan struct{})
			go func() { closeFn(); close(done) }()
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Fatal("Close waits for the running handler")
			}
			if got := c.Stats().BufferedBytes; got > 40<<10 {
				t.Fatalf("%d bytes still buffered after Close (queued items not discarded)", got)
			}
			close(block)
			waitFor(t, func() bool { return c.Stats().BufferedBytes == 0 })
			time.Sleep(100 * time.Millisecond)
			if n := runs.Load(); n != 1 {
				t.Fatalf("%d handler invocations, want only the one that was running", n)
			}
			// New items after Close are not delivered either.
			produce()
			time.Sleep(100 * time.Millisecond)
			if n := runs.Load(); n != 1 {
				t.Fatalf("handler started after Close: %d", n)
			}
		})
	}
}

// Bug: after Close, events already queued behind a blocked handler still
// ran once the handler returned.
func TestNoQueuedEventsAfterClose(t *testing.T) {
	srv := startServer(t)
	a := dialT(t, srv, WithHandlerWorkers(1, 16))
	b := dialT(t, srv)
	ctx := ctxT(t)
	release := make(chan struct{})
	var calls atomic.Int32
	_, err := a.Listen(ctx, func(Event) {
		if calls.Add(1) == 1 {
			<-release
		}
	}, "e")
	if err != nil {
		t.Fatal(err)
	}
	b.Send(ctx, "e", nil)
	waitFor(t, func() bool { return calls.Load() == 1 })
	b.Send(ctx, "e", nil)
	b.Send(ctx, "e", nil)
	time.Sleep(50 * time.Millisecond) // the second and third are queued
	a.Close()
	close(release)
	time.Sleep(100 * time.Millisecond)
	if got := calls.Load(); got != 1 {
		t.Fatalf("%d handler calls after Close, want 1", got)
	}
}

func TestCloseFromHandler(t *testing.T) {
	srv := startServer(t)
	server := dialT(t, srv)
	client := dialT(t, srv)
	ctx := ctxT(t)
	closed := make(chan struct{})
	_, err := server.AddObject(ctx, "quit", []Method{{Name: "now", Handler: func(ctx context.Context, r *Request) error {
		server.Close()
		close(closed)
		return nil
	}}})
	if err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	client.Call(short, "quit", "now", nil) // the reply may or may not arrive
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close called from a handler did not return")
	}
}

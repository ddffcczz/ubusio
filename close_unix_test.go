//go:build unix

package ubusio

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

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
		for range 4 {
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

// Backoff functions are user code: closing from them must not deadlock.
func TestCloseFromBackoff(t *testing.T) {
	for _, which := range []string{"reconnect", "restore"} {
		t.Run(which, func(t *testing.T) {
			srv := startServer(t)
			var conn atomic.Pointer[Conn]
			res := make(chan error, 1)
			closeIt := func(int) time.Duration {
				if c := conn.Swap(nil); c != nil {
					res <- c.Close()
				}
				return time.Millisecond
			}
			opts := []Option{WithReconnect(closeIt)}
			if which == "restore" {
				opts = []Option{quickBackoff(), WithRestoreRetry(3, closeIt)}
			}
			c := dialT(t, srv, opts...)
			if _, err := c.AddObject(ctxT(t), "svc", nil); err != nil {
				t.Fatal(err)
			}
			conn.Store(c)
			if which == "restore" {
				restartWithSquatter(t, srv, "svc")
			} else {
				srv.DropClients()
			}
			if err := recvErr(t, res, "Close"); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// After a forced close only the workers still inside user handlers remain,
// and they end with the handlers.
func TestNoLibraryGoroutinesAfterForcedClose(t *testing.T) {
	for name, force := range map[string]func(t *testing.T, c *Conn){
		"Close": func(t *testing.T, c *Conn) { c.Close() },
		"Shutdown deadline": func(t *testing.T, c *Conn) {
			if err := c.Shutdown(shortCtx(t, 100*time.Millisecond)); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal(err)
			}
		},
		"Close while reconnecting": func(t *testing.T, c *Conn) { c.Close() },
	} {
		t.Run(name, func(t *testing.T) {
			srv := startServer(t)
			caller := dialT(t, srv)
			c := dialT(t, srv, quickBackoff(), WithHandlerWorkers(4, 64))
			block, started := make(chan struct{}), make(chan struct{}, 1)
			defer func() {
				select {
				case <-block:
				default:
					close(block)
				}
			}()
			o, err := c.AddObject(ctxT(t), "svc", []Method{
				{Name: "hang", Handler: func(context.Context, *Request) error { started <- struct{}{}; <-block; return nil }},
				{Name: "defer", Handler: func(_ context.Context, r *Request) error { r.Defer(); return nil }},
			})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.Listen(ctxT(t), func(Event) {}, "e"); err != nil {
				t.Fatal(err)
			}
			if _, err := c.NewSubscriber(ctxT(t), func(context.Context, *Request) error { return nil }); err != nil {
				t.Fatal(err)
			}
			if _, err := c.Monitor(ctxT(t), func(MonitorEvent) {}); err != nil {
				t.Fatal(err)
			}
			id := o.ID()
			go caller.CallID(shortCtx(t, time.Second), id, "defer", nil)
			go caller.CallID(shortCtx(t, time.Second), id, "hang", nil)
			await(t, started, "handler")
			if name == "Close while reconnecting" {
				srv.SetRefuse(true)
				srv.DropClients()
				waitFor(t, func() bool { return c.ID() == 0 })
			}
			caller.Close()
			force(t, c)
			var left []string
			for end := time.Now().Add(quick); ; time.Sleep(10 * time.Millisecond) {
				if left = libraryGoroutines(); len(left) == 1 && strings.Contains(left[0], "callHandler") {
					break
				}
				if time.Now().After(end) {
					t.Fatalf("goroutines left:\n%s", strings.Join(left, "\n\n"))
				}
			}
			close(block)
			expectNoLeakedGoroutines(t)
		})
	}
}

// A forced close ends the library's waiting and its own goroutines, not the
// handlers: each kind of handler goes on past it, sees only its context
// cancelled, where it has one, and still has its effects when released.
func TestForcedCloseDoesNotStopHandlers(t *testing.T) {
	for name, force := range map[string]func(*testing.T, *Conn){
		"Close": func(_ *testing.T, c *Conn) { c.Close() },
		"Shutdown deadline": func(t *testing.T, c *Conn) {
			if err := c.Shutdown(shortCtx(t, 100*time.Millisecond)); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal(err)
			}
			if c.ID() != 0 {
				t.Fatal("connection still up")
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			srv := startServer(t)
			other := dialT(t, srv)
			c := dialT(t, srv, WithHandlerWorkers(8, 64))
			release := make(chan struct{})
			releaseHandlers := sync.OnceFunc(func() { close(release) })
			defer releaseHandlers()
			started := make(chan string, 16)
			var effects atomic.Int32
			var methodCtx atomic.Value
			hang := func(kind string) {
				started <- kind
				transitionHang(release)
				effects.Add(1) // what a handler does after the close
			}
			if _, err := c.AddObject(ctxT(t), "svc", []Method{{Name: "m", Handler: func(hctx context.Context, _ *Request) error {
				methodCtx.Store(hctx)
				hang("method")
				return nil
			}}}); err != nil {
				t.Fatal(err)
			}
			if _, err := c.Listen(ctxT(t), func(Event) { hang("event") }, "e"); err != nil {
				t.Fatal(err)
			}
			src, err := other.AddObject(ctxT(t), "src", []Method{{Name: "m", Handler: func(context.Context, *Request) error { return nil }}})
			if err != nil {
				t.Fatal(err)
			}
			s, err := c.NewSubscriber(ctxT(t), func(context.Context, *Request) error { hang("notification"); return nil })
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Subscribe(ctxT(t), "src"); err != nil {
				t.Fatal(err)
			}
			go other.Call(shortCtx(t, time.Second), "svc", "m", nil)
			if err := other.Send(ctxT(t), "e", nil); err != nil {
				t.Fatal(err)
			}
			if err := src.Notify(ctxT(t), "n", nil); err != nil {
				t.Fatal(err)
			}
			for range 3 {
				select {
				case <-started:
				case <-time.After(quick):
					t.Fatal("handlers not started")
				}
			}
			other.Close()
			force(t, c)
			var hung, own []string
			for end := time.Now().Add(quick); ; time.Sleep(time.Millisecond) {
				if hung, own = goroutines(); len(own) == 0 || time.Now().After(end) {
					break
				}
			}
			if len(own) != 0 {
				t.Fatalf("library goroutines left:\n%s", strings.Join(own, "\n\n"))
			}
			if len(hung) != 3 || effects.Load() != 0 {
				t.Fatalf("%d handlers still running, %d effects", len(hung), effects.Load())
			}
			if methodCtx.Load().(context.Context).Err() == nil {
				t.Error("method context not cancelled")
			}
			releaseHandlers()
			waitFor(t, func() bool { return effects.Load() == 3 })
			expectNoLeakedGoroutines(t)
		})
	}
}

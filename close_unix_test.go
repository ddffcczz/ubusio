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

// Close fails registrations in flight like any pending request.
func TestCloseFailsRegistrationInFlight(t *testing.T) {
	for name, register := range map[string]func(context.Context, *Conn) error{
		"object":   func(ctx context.Context, c *Conn) error { _, err := c.AddObject(ctx, "svc", nil); return err },
		"listener": func(ctx context.Context, c *Conn) error { _, err := c.Listen(ctx, func(Event) {}, "x"); return err },
		"subscriber": func(ctx context.Context, c *Conn) error {
			_, err := c.NewSubscriber(ctx, func(context.Context, *Request) error { return nil })
			return err
		},
		"monitor": func(ctx context.Context, c *Conn) error { _, err := c.Monitor(ctx, func(MonitorEvent) {}); return err },
	} {
		t.Run(name, func(t *testing.T) {
			srv := startServer(t)
			c := dialT(t, srv)
			stall(t, srv, c)
			res := make(chan error, 1)
			go func() { res <- register(context.Background(), c) }()
			pending(t, res, "registration")
			c.Close()
			if err := recvErr(t, res, "registration"); !errors.Is(err, ErrClosed) {
				t.Fatal(err)
			}
		})
	}
}

// Close does not return while the library's own goroutines are running.
func TestCloseWaitsForLibraryGoroutines(t *testing.T) {
	c := dialT(t, startServer(t))
	block := make(chan struct{})
	c.spawn(func() { <-block })
	res := make(chan error, 1)
	go func() { res <- c.Close() }()
	pending(t, res, "Close")
	close(block)
	recvErr(t, res, "Close")
}

// gate blocks the first worker that picks a job once armed.
type gate struct {
	armed   atomic.Bool
	at, go_ chan struct{}
}

func newGate() *gate { return &gate{at: make(chan struct{}, 1), go_: make(chan struct{})} }

func (g *gate) hook() {
	if g.armed.Load() {
		select {
		case g.at <- struct{}{}:
		default:
		}
		<-g.go_
	}
}

// No callback begins once the connection entered Closed, neither while
// Close is still tearing down (the session is still alive then) nor after
// it returned, also not for work a worker had already picked from its
// queue.
func TestNoHandlerStartsAfterClose(t *testing.T) {
	type setup func(t *testing.T, c, other *Conn, run func()) (trigger func())
	method := func(context.Context, *Request) error { return nil }
	for name, prepare := range map[string]setup{
		"method": func(t *testing.T, c, other *Conn, run func()) func() {
			o, err := c.AddObject(ctxT(t), "svc", []Method{{Name: "m", Handler: func(context.Context, *Request) error { run(); return nil }}})
			if err != nil {
				t.Fatal(err)
			}
			return func() { go other.CallID(context.Background(), o.ID(), "m", nil) }
		},
		"event": func(t *testing.T, c, other *Conn, run func()) func() {
			if _, err := c.Listen(ctxT(t), func(Event) { run() }, "e"); err != nil {
				t.Fatal(err)
			}
			return func() { other.Send(ctxT(t), "e", nil) }
		},
		"notification": func(t *testing.T, c, other *Conn, run func()) func() {
			o, err := other.AddObject(ctxT(t), "src", []Method{{Name: "m", Handler: method}})
			if err != nil {
				t.Fatal(err)
			}
			s, err := c.NewSubscriber(ctxT(t), func(context.Context, *Request) error { run(); return nil })
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Subscribe(ctxT(t), "src"); err != nil {
				t.Fatal(err)
			}
			return func() { o.Notify(ctxT(t), "n", nil) }
		},
		"target removed": func(t *testing.T, c, other *Conn, run func()) func() {
			o, err := other.AddObject(ctxT(t), "src", []Method{{Name: "m", Handler: method}})
			if err != nil {
				t.Fatal(err)
			}
			s, err := c.NewSubscriber(ctxT(t), method, OnTargetRemoved(func(uint32, string) { run() }))
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Subscribe(ctxT(t), "src"); err != nil {
				t.Fatal(err)
			}
			return func() { o.Close() }
		},
		"subscribers": func(t *testing.T, c, other *Conn, run func()) func() {
			if _, err := c.AddObject(ctxT(t), "svc", []Method{{Name: "m", Handler: method}}, OnSubscribers(func(bool) { run() })); err != nil {
				t.Fatal(err)
			}
			s, err := other.NewSubscriber(ctxT(t), method)
			if err != nil {
				t.Fatal(err)
			}
			return func() { go s.Subscribe(context.Background(), "svc") }
		},
		"monitor": func(t *testing.T, c, other *Conn, run func()) func() {
			if _, err := c.Monitor(ctxT(t), func(MonitorEvent) { run() }); err != nil {
				t.Fatal(err)
			}
			return func() { other.Lookup(ctxT(t), "nothing") }
		},
		"target gone at restore": func(t *testing.T, c, other *Conn, run func()) func() {
			o, err := other.AddObject(ctxT(t), "src", []Method{{Name: "m", Handler: method}})
			if err != nil {
				t.Fatal(err)
			}
			s, err := c.NewSubscriber(ctxT(t), method, OnTargetRemoved(func(uint32, string) { run() }))
			if err != nil {
				t.Fatal(err)
			}
			if err := s.SubscribeID(ctxT(t), o.ID()); err != nil {
				t.Fatal(err)
			}
			return nil // the caller drops the connections
		},
	} {
		for _, when := range []string{"during Close", "after Close"} {
			t.Run(name+"/"+when, func(t *testing.T) {
				srv := startServer(t)
				g := newGate()
				var pause atomic.Bool
				entered, resume := make(chan struct{}), make(chan struct{})
				c := dialT(t, srv, quickBackoff(), withHooks(testHooks{
					afterTake: g.hook,
					closing: func() {
						if pause.CompareAndSwap(true, false) {
							close(entered)
							<-resume
						}
					},
				}))
				other := dialT(t, srv)
				var ran atomic.Int32
				trigger := prepare(t, c, other, func() { ran.Add(1) })
				if trigger == nil {
					trigger = srv.DropClients
				}
				g.armed.Store(true)
				trigger()
				await(t, g.at, "worker")
				pause.Store(when == "during Close")
				closed := make(chan error, 1)
				go func() { closed <- c.Close() }()
				if when == "during Close" {
					await(t, entered, "teardown")
				} else {
					recvErr(t, closed, "Close")
				}
				before := ran.Load()
				close(g.go_)
				time.Sleep(200 * time.Millisecond)
				n := ran.Load() - before
				if when == "during Close" {
					close(resume)
					recvErr(t, closed, "Close")
				}
				if n != 0 {
					t.Fatalf("%d callbacks began %s", n, when)
				}
			})
		}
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
			var once sync.Once
			defer once.Do(func() { close(release) })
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
			for i := 0; i < 3; i++ {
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
			once.Do(func() { close(release) })
			waitFor(t, func() bool { return effects.Load() == 3 })
			expectNoLeakedGoroutines(t)
		})
	}
}

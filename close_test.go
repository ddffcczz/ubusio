package ubusio

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
)

// After Close, what queued handlers held is released at once and
// nothing queued runs; the one running job returns its share when it
// ends. Nothing stays in the budget.
func TestConnCloseReleasesQueuedWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		ctx := ctxT(t)
		server := dialPipeT(t, n, WithHandlerWorkers(1, 64))
		other := dialPipeT(t, n)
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
		for range 10 {
			go other.Call(cctx, "svc", "m", map[string]any{"s": big})
		}
		for range 10 {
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
		requireSettled(t, func() bool { return server.Stats().BufferedBytes == 0 }, "buffered bytes not released after the running handler returned")
		time.Sleep(100 * time.Millisecond)
		if runs.Load() != ran {
			t.Fatalf("queued handlers ran after Close: %d -> %d", ran, runs.Load())
		}
		if server.budget.used.Load() != 0 {
			t.Fatal("budget not empty")
		}
	})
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
			requireSettled(t, obj.HasSubscribers, "subscriber did not attach to the object")
			return func() { s.Close() }, func() { obj.Notify(ctxT(t), "n", blobmsg.Table{{Name: "s", Value: big}}) }
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := newPipeNet(t)
				c := dialPipeT(t, n, WithHandlerWorkers(2, 64))
				other := dialPipeT(t, n)
				started := make(chan struct{}, 1)
				block := make(chan struct{})
				var runs atomic.Int32
				closeFn, produce := tc.setup(t, c, other, started, block, &runs)
				for range 8 {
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
				requireSettled(t, func() bool { return c.Stats().BufferedBytes == 0 }, "buffered bytes not released after the running handler returned")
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
		})
	}
}

// Bug: after Close, events already queued behind a blocked handler still
// ran once the handler returned.
func TestNoQueuedEventsAfterClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		a := dialPipeT(t, n, WithHandlerWorkers(1, 16))
		b := dialPipeT(t, n)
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
		requireSettled(t, func() bool { return calls.Load() == 1 }, "first handler call did not start")
		b.Send(ctx, "e", nil)
		b.Send(ctx, "e", nil)
		time.Sleep(50 * time.Millisecond) // the second and third are queued
		a.Close()
		close(release)
		time.Sleep(100 * time.Millisecond)
		if got := calls.Load(); got != 1 {
			t.Fatalf("%d handler calls after Close, want 1", got)
		}
	})
}

func TestCloseFromHandler(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		server := dialPipeT(t, n)
		client := dialPipeT(t, n)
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
	})
}

// Close and Shutdown do not wait for the registration or monitor locks,
// and never do I/O under the connection mutex.
func TestCloseDoesNotWaitForRegistrationLocks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		ctx := ctxT(t)
		c := dialPipeT(t, n)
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
	})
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
			synctest.Test(t, func(t *testing.T) {
				n := newPipeNet(t)
				srv := n.server()
				c := dialPipeT(t, n)
				stall(t, srv, c)
				res := make(chan error, 1)
				go func() { res <- register(context.Background(), c) }()
				pending(t, res, "registration")
				c.Close()
				if err := recvErr(t, res, "registration"); !errors.Is(err, ErrClosed) {
					t.Fatal(err)
				}
			})
		})
	}
}

// Close does not return while the library's own goroutines are running.
func TestCloseWaitsForLibraryGoroutines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := dialPipeT(t, newPipeNet(t))
		block := make(chan struct{})
		c.spawn(func() { <-block })
		res := make(chan error, 1)
		go func() { res <- c.Close() }()
		pending(t, res, "Close")
		close(block)
		recvErr(t, res, "Close")
	})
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
				synctest.Test(t, func(t *testing.T) {
					n := newPipeNet(t)
					g := newGate()
					var pause atomic.Bool
					entered, resume := make(chan struct{}), make(chan struct{})
					c := dialPipeT(t, n, quickBackoff(), withHooks(testHooks{
						afterTake: g.hook,
						closing: func() {
							if pause.CompareAndSwap(true, false) {
								close(entered)
								<-resume
							}
						},
					}))
					other := dialPipeT(t, n)
					var ran atomic.Int32
					trigger := prepare(t, c, other, func() { ran.Add(1) })
					if trigger == nil {
						trigger = n.server().DropClients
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
					began := ran.Load() - before
					if when == "during Close" {
						close(resume)
						recvErr(t, closed, "Close")
					}
					if began != 0 {
						t.Fatalf("%d callbacks began %s", began, when)
					}
				})
			})
		}
	}
}

// Backoff functions are user code: closing from them must not deadlock.
func TestCloseFromBackoff(t *testing.T) {
	for _, which := range []string{"reconnect", "restore"} {
		t.Run(which, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				n := newPipeNet(t)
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
				c := dialPipeT(t, n, opts...)
				if _, err := c.AddObject(ctxT(t), "svc", nil); err != nil {
					t.Fatal(err)
				}
				conn.Store(c)
				if which == "restore" {
					n.restartWithSquatter(t, "svc")
				} else {
					n.server().DropClients()
				}
				if err := recvErr(t, res, "Close"); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

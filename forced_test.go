//go:build unix

package ubusio

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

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

// A descriptor that a forced close has closed is not handed to anybody as
// if it were usable.
func TestForcedCloseDescriptorNotHandedOver(t *testing.T) {
	t.Run("CallFD", func(t *testing.T) {
		srv := startServer(t)
		server, client := dialT(t, srv), dialT(t, srv)
		_, w := pipeT(t)
		serveFD(t, server, func(_ context.Context, r *Request) error { return r.SetReplyFD(w) })
		client.fds.closeAll() // what a concurrent forced close does
		_, fd, err := client.CallFD(ctxT(t), "fd.svc", "m", nil, nil)
		if !errors.Is(err, ErrClosed) || fd != nil {
			t.Fatalf("fd %v, err %v", fd, err)
		}
	})
	t.Run("TakeFD", func(t *testing.T) {
		srv := startServer(t)
		server, client := dialT(t, srv), dialT(t, srv)
		_, w := pipeT(t)
		got := make(chan *os.File, 1)
		serveFD(t, server, func(_ context.Context, r *Request) error {
			server.fds.closeAll()
			got <- r.TakeFD()
			return nil
		})
		client.CallFD(ctxT(t), "fd.svc", "m", nil, w)
		select {
		case f := <-got:
			if f != nil {
				t.Fatal("handed out a closed descriptor")
			}
		case <-time.After(quick):
			t.Fatal("no call")
		}
	})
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

//go:build unix

package ubusio

import (
	"context"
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

// refusingServer restarts srv as a daemon that accepts and drops every
// connection.
func refusingServer(t *testing.T, srv *fakeubusd.Server) *fakeubusd.Server {
	t.Helper()
	n := restart(t, srv)
	n.SetRefuse(true)
	return n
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

func shortCtx(t testing.TB, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func pending(t testing.TB, ch <-chan error, what string) {
	t.Helper()
	select {
	case err := <-ch:
		t.Fatalf("%s returned early: %v", what, err)
	case <-time.After(150 * time.Millisecond):
	}
}

// restartRefusing restarts ubusd without letting clients back in, so that
// the test can prepare the new daemon first.
func restartRefusing(t *testing.T, srv *fakeubusd.Server) (n *fakeubusd.Server, admit func()) {
	t.Helper()
	n = refusingServer(t, srv)
	return n, func() { n.SetRefuse(false) }
}

// stall stops the daemon from reading c's next messages. The read already
// waiting takes one more message, which a lookup provides.
func stall(t testing.TB, srv *fakeubusd.Server, c *Conn) (resume func()) {
	t.Helper()
	resume = srv.PauseRead()
	t.Cleanup(resume)
	c.Lookup(ctxT(t), "none")
	return resume
}

func quickBackoff() Option {
	return WithReconnect(func(int) time.Duration { return 10 * time.Millisecond })
}

// transitionHang is where a user handler of these tests hangs, so that its
// goroutine can be told from the library's own.
//
//go:noinline
func transitionHang(release <-chan struct{}) { <-release }

// goroutines splits the goroutines running library code into those inside
// a hanging user handler and the library's own.
func goroutines() (hung, own []string) {
	for _, g := range libraryGoroutines() {
		if strings.Contains(g, "ubusio.transitionHang") {
			hung = append(hung, g)
		} else {
			own = append(own, g)
		}
	}
	return hung, own
}

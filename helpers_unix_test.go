//go:build unix

package ubusio

import (
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ddffcczz/ubusio/internal/fakeubusd"
)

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
	for range 4 {
		go func() { errs <- c.Send(ctx, "big", big) }()
	}
	waitFor(t, func() bool { return len(c.sessionNow().wlock) == 1 })
	time.Sleep(100 * time.Millisecond)
	return resume, errs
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

// restartRefusing restarts ubusd without letting clients back in, so that
// the test can prepare the new daemon first.
func restartRefusing(t *testing.T, srv *fakeubusd.Server) (n *fakeubusd.Server, admit func()) {
	t.Helper()
	n = refusingServer(t, srv)
	return n, func() { n.SetRefuse(false) }
}

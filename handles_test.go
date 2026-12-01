package ubusio

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestHandlesCloseOnDone(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv)
	pub := dialT(t, srv)
	ctx := ctxT(t)

	life, end := context.WithCancel(context.Background())
	obj, err := c.AddObject(ctx, "bound", nil)
	if err != nil {
		t.Fatal(err)
	}
	obj.CloseOnDone(life)
	l, err := c.Listen(ctx, func(Event) {}, "x")
	if err != nil {
		t.Fatal(err)
	}
	l.CloseOnDone(life)
	target, err := pub.AddObject(ctx, "target", nil)
	if err != nil {
		t.Fatal(err)
	}
	sub, err := c.Subscribe(ctx, "target", func(context.Context, *Request) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	sub.CloseOnDone(life)
	waitFor(t, target.HasSubscribers)

	end()
	waitFor(t, func() bool { return !srv.HasPath("bound") && !target.HasSubscribers() })
	// The watcher listener of the subscriber stays; the user listener
	// is gone.
	waitFor(t, func() bool { return srv.PatternCount() <= 1 })

	for _, err := range []error{obj.Close(), l.Close(), sub.Close(), obj.Remove(ctx)} {
		if err != nil {
			t.Fatalf("second close: %v", err)
		}
	}
	if _, err := c.Subscribe(ctx, "missing", func(context.Context, *Request) error { return nil }); !errors.Is(err, StatusNotFound) {
		t.Fatalf("subscribe to missing object: %v", err)
	}
}

func TestStatsCounters(t *testing.T) {
	srv := startServer(t)
	a := dialT(t, srv, WithHandlerWorkers(1, 1))
	b := dialT(t, srv)
	ctx := ctxT(t)
	block := make(chan struct{})
	l, err := a.Listen(ctx, func(Event) { <-block }, "e")
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		b.Send(ctx, "e", nil)
	}
	waitFor(t, func() bool { return l.Dropped() > 0 })
	close(block)
	if got := a.Stats().DroppedEvents; got != l.Dropped() {
		t.Fatalf("stats %d, listener %d", got, l.Dropped())
	}
}

// TestWriteTimeout uses a server that greets and then never reads: the
// write must end within the write timeout even without a context
// deadline.
func TestWriteTimeout(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "ubusio")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "stuck.sock")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		nc, err := ln.Accept()
		if err != nil {
			return
		}
		hello := make([]byte, 12)
		binary.BigEndian.PutUint32(hello[4:], 0x1234)
		binary.BigEndian.PutUint32(hello[8:], 4)
		nc.Write(hello)
		time.Sleep(10 * time.Second)
		nc.Close()
	}()
	c, err := Dial(ctxT(t), WithSocketPath(path), WithRequestTimeout(0), WithWriteTimeout(200*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	payload := map[string]any{"p": strings.Repeat("x", 900<<10)}
	start := time.Now()
	var lastErr error
	for i := 0; i < 20 && time.Since(start) < 5*time.Second; i++ {
		_, lastErr = c.CallID(context.Background(), 0x1234, "m", payload)
		if errors.Is(lastErr, ErrWriteTimeout) || errors.Is(lastErr, ErrConnectionLost) {
			break
		}
	}
	if !errors.Is(lastErr, ErrWriteTimeout) && !errors.Is(lastErr, ErrConnectionLost) {
		t.Fatalf("got %v", lastErr)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatal("write blocked")
	}
}

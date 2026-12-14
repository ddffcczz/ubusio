//go:build unix

package ubusio

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"
)

// The removal that follows an ambiguous monitor registration cannot take
// away the retry.
func TestMonitorRetryAfterAmbiguousAdd(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	for i := 0; i < 30; i++ {
		c := dialT(t, srv)
		_, release := srv.Hold("add")
		short, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
		_, err := c.Monitor(short, func(MonitorEvent) {})
		cancel()
		release()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("first: %v", err)
		}
		if _, err := c.Monitor(ctx, func(MonitorEvent) {}); err != nil {
			t.Fatalf("retry: %v", err)
		}
		// Anything sent earlier has been handled once this returns.
		c.Lookup(ctx, "nothing")
		time.Sleep(2 * time.Millisecond)
		if n := srv.MonitorCount(); n != 1 {
			t.Fatalf("run %d: %d monitors after the retry", i, n)
		}
		c.Close()
		waitFor(t, func() bool { return srv.MonitorCount() == 0 })
	}
}

// A new monitor waits for the removal of the closed one, which therefore
// cannot take the new one away.
func TestMonitorAfterCloseInProgress(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv)
	m1, err := c.Monitor(ctx, func(MonitorEvent) {})
	if err != nil {
		t.Fatal(err)
	}
	seen, release := srv.Hold("remove")
	defer release()
	closed := make(chan error, 1)
	go func() { closed <- m1.Close() }()
	await(t, seen, "remove")
	added := make(chan error, 1)
	go func() { _, err := c.Monitor(ctx, func(MonitorEvent) {}); added <- err }()
	pending(t, added, "Monitor")
	release()
	if err := recvErr(t, closed, "Close"); err != nil {
		t.Fatal(err)
	}
	if err := recvErr(t, added, "Monitor"); err != nil {
		t.Fatal(err)
	}
	if n := srv.MonitorCount(); n != 1 {
		t.Fatalf("%d monitors", n)
	}
	for i := 0; i < 200; i++ {
		c2 := dialT(t, srv)
		a, err := c2.Monitor(ctx, func(MonitorEvent) {})
		if err != nil {
			t.Fatal(err)
		}
		first := make(chan struct{})
		go func() { a.Close(); close(first) }()
		for {
			_, err = c2.Monitor(ctx, func(MonitorEvent) {})
			if !errors.Is(err, ErrMonitorActive) {
				break
			}
		}
		if err != nil {
			t.Fatal(err)
		}
		await(t, first, "Close")
		if n := srv.MonitorCount(); n != 2 {
			t.Fatalf("round %d: %d monitors", i, n)
		}
		c2.Close()
		waitFor(t, func() bool { return srv.MonitorCount() == 1 })
	}
}

func TestMonitorRefusalKeepsMessageLimit(t *testing.T) {
	srv := startServer(t)
	srv.SetNonRoot(true)
	c := dialT(t, srv)
	if _, err := c.Monitor(ctxT(t), func(MonitorEvent) {}); !errors.Is(err, StatusPermissionDenied) {
		t.Fatal(err)
	}
	if c.sessionNow().bigMonitor.Load() {
		t.Fatal("large reports still accepted")
	}
}

// Every change of the monitor slot waits for the monitor operation lock.
func TestMonitorChangesSerialised(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv)
	if err := c.monOp.Lock(ctxT(t)); err != nil {
		t.Fatal(err)
	}
	res := make(chan error, 1)
	go func() { _, err := c.Monitor(ctxT(t), func(MonitorEvent) {}); res <- err }()
	pending(t, res, "Monitor")
	if n := srv.MonitorCount(); n != 0 {
		t.Fatalf("%d monitors", n)
	}
	c.monOp.Unlock()
	if err := recvErr(t, res, "Monitor"); err != nil {
		t.Fatal(err)
	}
}

// A monitor report bigger than a lowered message limit is accepted only
// while a monitor is registered on the session; otherwise it is a
// protocol violation like any oversized message.
func TestBigMonitorFrameNeedsAMonitor(t *testing.T) {
	path := evilServer(t, func(nc *net.UnixConn) {
		var hb [frameHeaderLen]byte
		if _, _, err := readFrame(nc, hb[:], 1<<20); err != nil {
			return
		}
		nc.Write(frameOf(msgMonitor, 1, 0, func(m *msgBuilder) { m.str(attrData, strings.Repeat("x", 200<<10)) }))
		readFrame(nc, hb[:], 1<<20)
	})
	c, err := Dial(ctxT(t), WithSocketPath(path), WithMaxMessageSize(4096))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx := ctxT(t)
	start := time.Now()
	if _, err := c.CallID(ctx, 5, "m", nil); !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("got %v after %v", err, time.Since(start))
	}
}

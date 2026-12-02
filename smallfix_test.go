//go:build unix

package ubusio

import (
	"context"
	"errors"
	"net"
	"strings"
	"syscall"
	"testing"
	"time"
)

// The reply limits apply to listings only, not to the lookup of one exact
// path (nor to the calls that need it).
func TestReplyLimitsDoNotApplyToExactPath(t *testing.T) {
	srv := startServer(t)
	server := dialT(t, srv)
	if _, err := server.AddObject(ctxT(t), "exact.path", []Method{{Name: "m", Handler: func(context.Context, *Request) error { return nil }}}); err != nil {
		t.Fatal(err)
	}
	c := dialT(t, srv, WithReplyLimits(1, 1))
	if _, err := c.Lookup(ctxT(t), "exact.path"); err != nil {
		t.Fatalf("exact lookup: %v", err)
	}
	if _, err := c.Call(ctxT(t), "exact.path", "m", nil); err != nil {
		t.Fatalf("call by path: %v", err)
	}
	if _, err := c.Objects(ctxT(t), "exact.path"); err != nil {
		t.Fatalf("exact listing: %v", err)
	}
	if _, err := c.Objects(ctxT(t), "exact.*"); !errors.Is(err, ErrTooManyReplies) {
		t.Fatalf("wildcard listing: %v", err)
	}
}

// truncatingServer answers one call with a status carrying more
// descriptors than the receive buffer takes, so that the kernel
// truncates the ancillary data.
func truncatingServer(t *testing.T) string {
	t.Helper()
	var fds []int
	for i := 0; i < maxRecvFDs+4; i++ {
		_, w := pipeT(t)
		fds = append(fds, int(w.Fd()))
	}
	return evilServer(t, func(nc *net.UnixConn) {
		var hb [frameHeaderLen]byte
		h, _, err := readFrame(nc, hb[:], 1<<20)
		if err != nil {
			return
		}
		f := frameOf(msgStatus, h.seq, 5, func(m *msgBuilder) { m.u32(attrObjID, 5); m.u32(attrStatus, 0) })
		nc.WriteMsgUnix(f, syscall.UnixRights(fds...), nil)
		readFrame(nc, hb[:], 1<<20) // wait for the client to close
	})
}

// Lost ancillary data: CallFD reports ErrFDLost without a file (nothing
// the library received stays open) and Stats counts the message.
func TestCallFDLostReturnsNoFile(t *testing.T) {
	c, err := Dial(ctxT(t), WithSocketPath(truncatingServer(t)))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_, fd, err := c.CallIDFD(ctxT(t), 5, "m", nil, nil)
	if err == nil {
		t.Skip("this kernel does not flag the truncation")
	}
	if !errors.Is(err, ErrFDLost) || fd != nil {
		t.Fatalf("fd %v, err %v", fd, err)
	}
	if got := c.Stats().FDsLost; got != 1 {
		t.Fatalf("FDsLost = %d", got)
	}
	c.fds.mu.Lock()
	n := len(c.fds.files)
	c.fds.mu.Unlock()
	if n != 0 {
		t.Fatalf("%d descriptors still tracked", n)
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

//go:build unix

package ubusio

import (
	"bytes"
	"context"
	"errors"
	"github.com/ddffcczz/ubusio/blobmsg"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"time"
)

// openFDs counts the descriptors of this process.
func openFDs(t testing.TB) int {
	t.Helper()
	// OpenWrt 21.02 has no /dev/fd.
	ents, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		ents, err = os.ReadDir("/dev/fd")
	}
	if err != nil {
		t.Skip("no list of open descriptors")
	}
	return len(ents)
}

// sendFDFrame writes a message with a descriptor from a raw peer.
func (p *rawPeer) sendFD(typ uint8, seq uint16, peer uint32, body rawAttrs, fd *os.File) {
	p.t.Helper()
	m := newMsg(typ, seq, peer)
	m.buf = append(m.buf, body...)
	frame, err := m.finish(DefaultMaxMessageSize)
	if err != nil {
		p.t.Fatal(err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, _, err := p.nc.(*net.UnixConn).WriteMsgUnix(frame, syscall.UnixRights(int(fd.Fd())), nil); err != nil {
		p.t.Fatal(err)
	}
}

// A hostile object owner floods a request with STATUS messages that carry
// descriptors; the process must not hold them while the caller is busy.
func TestFDFloodNotHeld(t *testing.T) {
	for _, mode := range []string{"Call", "CallEach", "CallFD"} {
		t.Run(mode, func(t *testing.T) {
			srv := startServer(t)
			peer := newRawPeer(t, srv)
			objID := peer.addObject("flood")
			c := dialT(t, srv)
			_, w := pipeT(t)
			base := openFDs(t)

			entered := make(chan struct{})
			release := make(chan struct{})
			done := make(chan error, 1)
			go func() {
				ctx := ctxT(t)
				var err error
				switch mode {
				case "Call":
					_, err = c.CallMany(ctx, "flood", "m", nil)
				case "CallEach":
					err = c.CallEach(ctx, "flood", "m", nil, func(blobmsg.Table) error {
						entered <- struct{}{}
						<-release
						return nil
					})
				case "CallFD":
					var fd *os.File
					_, fd, err = c.CallFD(ctx, "flood", "m", nil, nil)
					if fd != nil {
						fd.Close()
					}
				}
				done <- err
			}()
			inv := peer.recv()
			if mode == "CallEach" {
				peer.replyData(inv, nil)
				<-entered // the callback is now blocked
			}
			for i := 0; i < 200; i++ {
				peer.sendFD(msgStatus, inv.seq, inv.peer,
					rawAttrs(nil).u32(attrObjID, objID).u32(attrStatus, 0), w)
			}
			time.Sleep(300 * time.Millisecond) // let the reader take them all
			held := openFDs(t) - base
			limit := 0
			if mode == "CallFD" {
				limit = 1 // the one descriptor the caller asked for
			}
			if held > limit {
				t.Fatalf("%d descriptors held while the call is busy", held)
			}
			if mode == "CallEach" {
				close(release)
			}
			if err := <-done; err != nil && mode != "CallEach" {
				t.Log("call:", err)
			}
		})
	}
}

// evilServer accepts one connection, greets it and hands the connection
// to serve.
func evilServer(t *testing.T, serve func(nc *net.UnixConn)) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "ubusioevil")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	path := filepath.Join(dir, "s")
	ln, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		nc, err := ln.Accept()
		if err != nil {
			return
		}
		defer nc.Close()
		m := newMsg(msgHello, 0, 9)
		f, _ := m.finish(DefaultMaxMessageSize)
		nc.Write(f)
		serve(nc.(*net.UnixConn))
	}()
	return path
}

func frameOf(typ uint8, seq uint16, peer uint32, build func(*msgBuilder)) []byte {
	m := newMsg(typ, seq, peer)
	build(m)
	f, _ := m.finish(DefaultMaxMessageSize)
	return f
}

// writeWithRights writes b with descriptor number fd attached (-1: none).
func writeWithRights(nc *net.UnixConn, b []byte, fd int) {
	if fd < 0 {
		nc.Write(b)
		return
	}
	nc.WriteMsgUnix(b, syscall.UnixRights(fd), nil)
}

// Descriptors on messages that ubus does not use them with (DATA, NOTIFY,
// an INVOKE for an unknown object), on a STATUS of a plain call, or
// attached to body bytes are closed and never moved to a neighbouring
// message.
func TestFDHostileServer(t *testing.T) {
	type probe struct{ r, w *os.File }
	var probes []probe
	newProbe := func() int {
		r, w := pipeT(t)
		probes = append(probes, probe{r, w})
		return int(w.Fd()) // taken here, not in the server goroutine
	}
	statusBody := func(m *msgBuilder) { m.u32(attrObjID, 5); m.u32(attrStatus, 0) }
	w1, w2, w3, w4 := newProbe(), newProbe(), newProbe(), newProbe()

	path := evilServer(t, func(nc *net.UnixConn) {
		var hb [frameHeaderLen]byte
		writeWithRights(nc, frameOf(msgNotify, 1, 0, func(m *msgBuilder) { m.u32(attrObjID, 1) }), w1)
		writeWithRights(nc, frameOf(msgInvoke, 2, 7, func(m *msgBuilder) { m.u32(attrObjID, 12345); m.str(attrMethod, "x") }), w2)
		for i := 0; i < 2; { // two calls
			h, _, err := readFrame(nc, hb[:], 1<<20)
			if err != nil {
				return
			}
			if h.typ != msgInvoke {
				continue // the client refusing the INVOKE above
			}
			if i == 0 {
				// DATA with a descriptor, then a plain STATUS.
				writeWithRights(nc, frameOf(msgData, h.seq, 5, func(m *msgBuilder) {
					m.u32(attrObjID, 5)
					m.nested(attrData, func(b []byte) ([]byte, error) { return b, nil })
				}), w3)
				writeWithRights(nc, frameOf(msgStatus, h.seq, 5, statusBody), -1)
			} else {
				// A STATUS whose descriptor is attached to its body, then
				// a plain STATUS for the next call must not get it.
				f := frameOf(msgStatus, h.seq, 5, statusBody)
				nc.Write(f[:frameHeaderLen])
				time.Sleep(30 * time.Millisecond)
				writeWithRights(nc, f[frameHeaderLen:], w4)
			}
			i++
		}
	})
	c, err := Dial(ctxT(t), WithSocketPath(path))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx := ctxT(t)
	if _, fd, err := c.CallIDFD(ctx, 5, "m", nil, nil); err != nil || fd != nil {
		t.Fatal(err, fd)
	}
	if _, fd, err := c.CallIDFD(ctx, 5, "m", nil, nil); err != nil || fd != nil {
		t.Fatalf("descriptor moved to a status: %v %v", fd, err)
	}
	for _, p := range probes[:3] {
		closedProbe(t, p.r, p.w)
	}
	// The kernel drops a descriptor attached to body bytes when the body
	// is read without ancillary buffer. macOS releases such in-flight
	// descriptors only in its lazy garbage collector, so this is checked
	// on Linux only.
	if runtime.GOOS == "linux" {
		closedProbe(t, probes[3].r, probes[3].w)
	}
}

// A descriptor attached to a body byte does not reach the next message.
func TestReadFrameConnBodyFD(t *testing.T) {
	a, b := unixPair(t)
	r, w := pipeT(t)
	f1 := testFrame(t, msgStatus, 1)
	f2 := testFrame(t, msgStatus, 2)
	go func() {
		a.Write(f1[:frameHeaderLen])
		time.Sleep(30 * time.Millisecond)
		sendRights(t, a, f1[frameHeaderLen:], int(w.Fd()))
		time.Sleep(30 * time.Millisecond)
		a.Write(f2)
	}()
	defer func() { a.Close(); b.Close() }()
	var hb [frameHeaderLen]byte
	oob := newOOB()
	for seq := uint16(1); seq <= 2; seq++ {
		h, _, fd, _, err := readFrameConn(b, hb[:], oob, 1<<16, nil)
		if err != nil || h.seq != seq || fd != nil {
			t.Fatal(h, fd, err)
		}
	}
	if runtime.GOOS != "linux" {
		t.Skip("macOS releases in-flight descriptors lazily; the delivery check above ran")
	}
	closedProbe(t, r, w)
}

func TestReceivedFileMalformed(t *testing.T) {
	if f, ok := receivedFile(bytes.Repeat([]byte{0xff}, 32)); f != nil || ok {
		t.Fatal(f, ok)
	}
}

// Too many descriptors for the receive buffer are reported as lost where
// the kernel flags the truncation (Linux).
func TestReadFrameConnTruncated(t *testing.T) {
	a, b := unixPair(t)
	var fds []int
	for i := 0; i < maxRecvFDs+4; i++ {
		_, w := pipeT(t)
		fds = append(fds, int(w.Fd()))
	}
	sendRights(t, a, testFrame(t, msgStatus, 1), fds...)
	var hb [frameHeaderLen]byte
	_, _, fd, lost, err := readFrameConn(b, hb[:], newOOB(), 1<<16, nil)
	if err != nil {
		t.Fatal(err)
	}
	if fd != nil {
		fd.Close()
	}
	if !lost {
		t.Skip("this kernel does not flag the truncation")
	}
}

var _ = context.Background

// A request keeps at most one descriptor, even if it wants one.
func TestRequestKeepsOneFD(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv)
	c.mu.Lock()
	s := c.sess
	c.mu.Unlock()
	req, err := s.newRequest(peerIs(0), nil, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	req.wantFD.Store(true)
	r, w := pipeT(t)
	for i := 0; i < 5; i++ {
		d, err := dupFile(w)
		if err != nil {
			t.Fatal(err)
		}
		c.fds.track(d)
		req.push(&message{header: header{typ: msgStatus}, fd: d})
	}
	w.Close()
	// One duplicate is still queued, the other four were closed.
	if got := len(c.fds.files); got != 1 {
		t.Fatalf("%d descriptors tracked, want 1", got)
	}
	req.release() // closes the queued one
	r.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := r.Read(make([]byte, 1)); err == nil || err.Error() != "EOF" {
		t.Fatalf("release did not close the queued descriptor: %v", err)
	}
}

// Descriptors tracked after the connection was closed are closed at once.
func TestFDTrackerAfterClose(t *testing.T) {
	var tr fdTracker
	tr.closeAll()
	r, w := pipeT(t)
	d, err := dupFile(w)
	if err != nil {
		t.Fatal(err)
	}
	tr.track(d)
	closedProbe(t, r, w)
}

// A second descriptor that arrives in a later piece of the header is
// closed; the first one is delivered.
func TestReadFrameConnExtraFDLaterPiece(t *testing.T) {
	a, b := unixPair(t)
	r1, w1 := pipeT(t)
	r2, w2 := pipeT(t)
	f := testFrame(t, msgStatus, 1)
	go func() {
		sendRights(t, a, f[:3], int(w1.Fd()))
		time.Sleep(30 * time.Millisecond)
		sendRights(t, a, f[3:], int(w2.Fd()))
	}()
	var hb [frameHeaderLen]byte
	_, _, fd, _, err := readFrameConn(b, hb[:], newOOB(), 1<<16, nil)
	if err != nil || fd == nil {
		t.Fatal(fd, err)
	}
	fd.Close()
	closedProbe(t, r1, w1)
	closedProbe(t, r2, w2)
}

// Queued work with descriptors and budget is released by a forced
// Shutdown.
func TestShutdownForcedReleasesEverything(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	server := dialT(t, srv, WithHandlerWorkers(1, 16))
	caller := dialT(t, srv)
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	server.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(context.Context, *Request) error {
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
		return nil
	}}})
	r, w := pipeT(t)
	cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	for i := 0; i < 5; i++ {
		go caller.CallFD(cctx, "svc", "m", nil, w)
	}
	<-started
	settle()
	sctx, scancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer scancel()
	if err := server.Shutdown(sctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v", err)
	}
	close(release)
	waitFor(t, func() bool { return server.budget.used.Load() == 0 })
	closedProbe(t, r, w)
	caller.Close()
	expectNoLeakedGoroutines(t)
}

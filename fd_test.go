//go:build unix

package ubusio

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
	"github.com/ddffcczz/ubusio/internal/blob"
)

func pipeT(t testing.TB) (r, w *os.File) {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close(); w.Close() })
	return r, w
}

func readAllTimeout(t testing.TB, r *os.File) string {
	t.Helper()
	r.SetReadDeadline(time.Now().Add(5 * time.Second))
	b, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// closedProbe closes the write end of a probe pipe and waits for the
// reader to see EOF, which happens only when every copy of the write
// end in this process (descriptors passed around included) is closed.
func closedProbe(t testing.TB, r, w *os.File) {
	t.Helper()
	w.Close()
	r.SetReadDeadline(time.Now().Add(3 * time.Second))
	if n, err := r.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("a copy of the descriptor is still open: %d %v", n, err)
	}
}

func serveFD(t testing.TB, c *Conn, h Handler) {
	t.Helper()
	if _, err := c.AddObject(ctxT(t), "fd.svc", []Method{{Name: "m", Handler: h}}); err != nil {
		t.Fatal(err)
	}
}

// A descriptor sent with a call reaches the handler, which can use it.
func TestFDCallerToHandler(t *testing.T) {
	srv := startServer(t)
	server, client := dialT(t, srv), dialT(t, srv)
	serveFD(t, server, func(ctx context.Context, r *Request) error {
		f := r.TakeFD()
		if f == nil || r.TakeFD() != nil {
			t.Error("TakeFD")
			return StatusInvalidArgument
		}
		defer f.Close()
		_, err := f.WriteString("hello")
		return err
	})
	r, w := pipeT(t)
	_, fd, err := client.CallFD(ctxT(t), "fd.svc", "m", nil, w)
	if err != nil || fd != nil {
		t.Fatal(err, fd)
	}
	w.Close() // the caller's copy; the handler's is closed by now
	if got := readAllTimeout(t, r); got != "hello" {
		t.Fatalf("got %q", got)
	}
}

// A descriptor attached to the final status reaches the caller.
func TestFDHandlerToCaller(t *testing.T) {
	srv := startServer(t)
	server, client := dialT(t, srv), dialT(t, srv)
	r, w := pipeT(t)
	serveFD(t, server, func(ctx context.Context, req *Request) error {
		if err := req.Reply(map[string]any{"x": int32(1)}); err != nil {
			return err
		}
		return req.SetReplyFD(w)
	})
	tab, fd, err := client.CallFD(ctxT(t), "fd.svc", "m", nil, nil)
	if err != nil || fd == nil {
		t.Fatal(err, fd)
	}
	if v, _ := tab.Int("x"); v != 1 {
		t.Fatalf("data %v", tab)
	}
	fd.WriteString("from caller")
	fd.Close()
	w.Close()
	if got := readAllTimeout(t, r); got != "from caller" {
		t.Fatalf("got %q", got)
	}
	// The library's duplicate was closed after sending: the reader sees
	// EOF only if no other copy of the write end is open (checked above).
}

func TestFDDeferredReply(t *testing.T) {
	srv := startServer(t)
	server, client := dialT(t, srv), dialT(t, srv)
	r, w := pipeT(t)
	serveFD(t, server, func(ctx context.Context, req *Request) error {
		req.Defer()
		go func() {
			req.SetReplyFD(w)
			req.Complete(nil)
		}()
		return nil
	})
	_, fd, err := client.CallIDFD(ctxT(t), mustLookup(t, client, "fd.svc"), "m", nil, nil)
	if err != nil || fd == nil {
		t.Fatal(err, fd)
	}
	fd.Write([]byte("d"))
	fd.Close()
	w.Close()
	if got := readAllTimeout(t, r); got != "d" {
		t.Fatalf("got %q", got)
	}
}

func mustLookup(t testing.TB, c *Conn, path string) uint32 {
	t.Helper()
	id, err := c.Lookup(ctxT(t), path)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// Every path that ends the life of a descriptor closes it.
func TestFDNoLeaks(t *testing.T) {
	srv := startServer(t)
	server, client := dialT(t, srv), dialT(t, srv)
	untouched := make(chan struct{}, 8)
	serveFD(t, server, func(ctx context.Context, req *Request) error {
		untouched <- struct{}{} // never takes the descriptor
		return nil
	})
	replyR, replyW := pipeT(t)
	if _, err := server.AddObject(ctxT(t), "fd.reply", []Method{{Name: "m", Handler: func(ctx context.Context, req *Request) error {
		return req.SetReplyFD(replyW)
	}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := server.AddObject(ctxT(t), "fd.panic", []Method{{Name: "m", Handler: func(ctx context.Context, req *Request) error {
		panic("boom")
	}}}); err != nil {
		t.Fatal(err)
	}
	r, w := pipeT(t)
	ctx := ctxT(t)

	// Handler ignores the descriptor.
	if _, _, err := client.CallFD(ctx, "fd.svc", "m", nil, w); err != nil {
		t.Fatal(err)
	}
	<-untouched
	// Unknown method and unknown object (refused by the daemon).
	if _, _, err := client.CallFD(ctx, "fd.svc", "nope", nil, w); !errors.Is(err, StatusMethodNotFound) {
		t.Fatal(err)
	}
	if _, _, err := client.CallIDFD(ctx, 0x7ffff000, "m", nil, w); !errors.Is(err, StatusNotFound) {
		t.Fatal(err)
	}
	// Handler panics while holding the descriptor.
	if _, _, err := client.CallFD(ctx, "fd.panic", "m", nil, w); err == nil {
		t.Fatal("expected an error")
	}
	// Reply descriptor to a caller that does not want it (Call).
	if _, err := client.Call(ctx, "fd.reply", "m", nil); err != nil {
		t.Fatal(err)
	}
	closedProbe(t, r, w)
	closedProbe(t, replyR, replyW)
}

func TestFDInvalidAndTooLarge(t *testing.T) {
	srv := startServer(t)
	server, client := dialT(t, srv), dialT(t, srv)
	serveFD(t, server, func(ctx context.Context, req *Request) error { return nil })
	_, w := pipeT(t)
	closed, _ := os.Open(os.DevNull)
	closed.Close()
	if _, _, err := client.CallFD(ctxT(t), "fd.svc", "m", nil, closed); !errors.Is(err, ErrInvalidFD) {
		t.Fatalf("closed file: %v", err)
	}
	huge := map[string]any{"s": strings.Repeat("x", client.opts.maxMessageSize)}
	if _, _, err := client.CallFD(ctxT(t), "fd.svc", "m", huge, w); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("too large: %v", err)
	}
	// The session is intact and the caller still owns w.
	if _, _, err := client.CallFD(ctxT(t), "fd.svc", "m", nil, w); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Stat(); err != nil {
		t.Fatalf("the library closed the caller's file: %v", err)
	}
}

// Closing the connection closes descriptors held by queued handlers and
// by requests that were never completed.
func TestFDConnClose(t *testing.T) {
	srv := startServer(t)
	server := dialT(t, srv, WithHandlerWorkers(1, 8))
	client := dialT(t, srv)
	block := make(chan struct{})
	started := make(chan struct{}, 1)
	defer close(block)
	serveFD(t, server, func(ctx context.Context, req *Request) error {
		started <- struct{}{}
		<-block
		return nil
	})
	r, w := pipeT(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	go client.CallFD(ctx, "fd.svc", "m", nil, w) // occupies the only worker
	<-started
	for i := 0; i < 3; i++ {
		go client.CallFD(ctx, "fd.svc", "m", nil, w) // queued behind it
	}
	// Wait until the daemon has delivered the calls (the stand-in does
	// not tell us): give the queue time to fill.
	time.Sleep(200 * time.Millisecond)
	server.Close()
	closedProbe(t, r, w)
}

func TestFDUncompletedReplyClosedOnClose(t *testing.T) {
	srv := startServer(t)
	server, client := dialT(t, srv), dialT(t, srv)
	r, w := pipeT(t)
	held := make(chan *Request, 1)
	serveFD(t, server, func(ctx context.Context, req *Request) error {
		req.Defer()
		held <- req
		return req.SetReplyFD(w)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	client.Call(ctx, "fd.svc", "m", nil)
	<-held
	w.Close()
	// The library's duplicate keeps the pipe open until Close.
	r.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	if _, err := r.Read(make([]byte, 1)); err == io.EOF {
		t.Fatal("duplicate was closed early")
	}
	server.Close()
	r.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := r.Read(make([]byte, 1)); err != io.EOF {
		t.Fatalf("duplicate leaked: %v", err)
	}
}

func TestSetReplyFDAfterComplete(t *testing.T) {
	srv := startServer(t)
	server, client := dialT(t, srv), dialT(t, srv)
	r, w := pipeT(t)
	errc := make(chan error, 1)
	serveFD(t, server, func(ctx context.Context, req *Request) error {
		req.Complete(nil)
		errc <- req.SetReplyFD(w)
		return nil
	})
	client.Call(ctxT(t), "fd.svc", "m", nil)
	if err := <-errc; !errors.Is(err, ErrAlreadyCompleted) {
		t.Fatal(err)
	}
	closedProbe(t, r, w)
}

// --- receive path ---

func unixPair(t testing.TB) (a, b *net.UnixConn) {
	t.Helper()
	dir, err := os.MkdirTemp("", "ubusiofd")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	ln, err := net.Listen("unix", filepath.Join(dir, "s"))
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	type res struct {
		c   net.Conn
		err error
	}
	ch := make(chan res, 1)
	go func() { c, err := ln.Accept(); ch <- res{c, err} }()
	d, err := net.Dial("unix", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	r := <-ch
	if r.err != nil {
		t.Fatal(r.err)
	}
	t.Cleanup(func() { d.Close(); r.c.Close() })
	return d.(*net.UnixConn), r.c.(*net.UnixConn)
}

func testFrame(t testing.TB, typ uint8, seq uint16) []byte {
	m := newMsg(typ, seq, 7)
	m.u32(attrStatus, 0)
	f, err := m.finish(DefaultMaxMessageSize)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func sendRights(t testing.TB, c *net.UnixConn, b []byte, fds ...int) {
	t.Helper()
	var oob []byte
	if len(fds) > 0 {
		oob = syscall.UnixRights(fds...)
	}
	if _, _, err := c.WriteMsgUnix(b, oob, nil); err != nil {
		t.Fatal(err)
	}
}

// The descriptor arrives with the first piece of a message, however the
// header is split; the next message has none.
func TestReadFrameConnSplitHeader(t *testing.T) {
	a, b := unixPair(t)
	r, w := pipeT(t)
	f1, f2 := testFrame(t, msgStatus, 1), testFrame(t, msgStatus, 2)
	go func() {
		sendRights(t, a, f1[:3], int(w.Fd()))
		time.Sleep(20 * time.Millisecond)
		a.Write(f1[3:9])
		time.Sleep(20 * time.Millisecond)
		a.Write(f1[9:])
		a.Write(f2)
	}()
	var hb [frameHeaderLen]byte
	oob := newOOB()
	h, _, fd, _, err := readFrameConn(b, hb[:], oob, 1<<16, nil)
	if err != nil || h.seq != 1 || fd == nil {
		t.Fatal(h, fd, err)
	}
	fd.WriteString("z")
	fd.Close()
	h, _, fd, _, err = readFrameConn(b, hb[:], oob, 1<<16, nil)
	if err != nil || h.seq != 2 || fd != nil {
		t.Fatal(h, fd, err)
	}
	w.Close()
	if got := readAllTimeout(t, r); got != "z" {
		t.Fatal(got)
	}
}

// Only one descriptor per message is accepted; the others are closed
// (more than maxRecvFDs in one message is left to the kernel).
func TestReadFrameConnExtraFDs(t *testing.T) {
	a, b := unixPair(t)
	var rs, ws []*os.File
	for i := 0; i < 3; i++ {
		r, w := pipeT(t)
		rs, ws = append(rs, r), append(ws, w)
	}
	sendRights(t, a, testFrame(t, msgInvoke, 1), int(ws[0].Fd()), int(ws[1].Fd()), int(ws[2].Fd()))
	var hb [frameHeaderLen]byte
	_, _, fd, _, err := readFrameConn(b, hb[:], newOOB(), 1<<16, nil)
	if err != nil {
		t.Fatal(err)
	}
	if fd != nil {
		fd.Close()
	}
	// Descriptors the kernel did not detach stay in flight until the
	// socket is closed (macOS).
	a.Close()
	b.Close()
	for i := range rs {
		closedProbe(t, rs[i], ws[i])
	}
}

// A descriptor followed by a failing read does not leak.
func TestReadFrameConnErrorsCloseFD(t *testing.T) {
	f := testFrame(t, msgStatus, 1)
	for _, cut := range []int{len(f) - 2, 5} { // truncated body, truncated header
		a, b := unixPair(t)
		r, w := pipeT(t)
		sendRights(t, a, f[:cut], int(w.Fd()))
		a.Close()
		var hb [frameHeaderLen]byte
		if _, _, fd, _, err := readFrameConn(b, hb[:], newOOB(), 1<<16, nil); err == nil || fd != nil {
			t.Fatal(fd, err)
		}
		closedProbe(t, r, w)
	}
}

// Fuzz the receive path with arbitrary bytes arriving in pieces, the
// first with a descriptor.
func FuzzReadFrameConn(f *testing.F) {
	f.Add(testFrame(f, msgStatus, 1), uint8(3), true)
	f.Add([]byte{0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3}, uint8(1), false)
	f.Fuzz(func(t *testing.T, in []byte, split uint8, withFD bool) {
		a, b := unixPair(t)
		r, w, _ := os.Pipe()
		defer r.Close()
		defer w.Close()
		go func() {
			n := int(split)
			if n > len(in) {
				n = len(in)
			}
			if withFD {
				a.WriteMsgUnix(in[:n], syscall.UnixRights(int(w.Fd())), nil)
			} else {
				a.Write(in[:n])
			}
			a.Write(in[n:])
			a.Close()
		}()
		var hb [frameHeaderLen]byte
		oob := newOOB()
		for {
			_, body, fd, _, err := readFrameConn(b, hb[:], oob, 1<<16, nil)
			if fd != nil {
				fd.Close()
			}
			if err != nil {
				return
			}
			parseAttrs(body)
		}
	})
}

var _ = blob.HeaderLen
var _ = blobmsg.TypeInt32

// A descriptor handed to the caller's code is never closed by the
// library afterwards: not on Close and not when the session is lost.
func TestFDOwnershipTransferred(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	server, client := dialT(t, srv), dialT(t, srv)
	replyR, replyW := pipeT(t)
	taken := make(chan *os.File, 1)
	if _, err := server.AddObject(ctx, "fd", []Method{{Name: "m", Handler: func(_ context.Context, r *Request) error {
		taken <- r.TakeFD()
		return r.SetReplyFD(replyW)
	}}}); err != nil {
		t.Fatal(err)
	}
	argR, argW := pipeT(t)
	_, got, err := client.CallFD(ctx, "fd", "m", nil, argW)
	if err != nil || got == nil {
		t.Fatal(got, err)
	}
	defer got.Close()
	held := <-taken
	defer held.Close()
	restart(t, srv) // both sessions are lost
	client.Close()
	server.Close()
	for name, p := range map[string][2]*os.File{"CallFD": {replyR, got}, "TakeFD": {argR, held}} {
		if _, err := p[1].WriteString("x"); err != nil {
			t.Fatalf("%s: the library closed a descriptor it handed over: %v", name, err)
		}
		p[0].SetReadDeadline(time.Now().Add(quick))
		if _, err := p[0].Read(make([]byte, 1)); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

// A descriptor that arrived together with lost ancillary data is closed,
// not returned.
func TestFDLostClosesReceivedFile(t *testing.T) {
	r, w := pipeT(t)
	d, err := dupFile(w)
	if err != nil {
		t.Fatal(err)
	}
	x := &fdExchange{recv: d, lost: true}
	if f, err := x.result(nil); f != nil || !errors.Is(err, ErrFDLost) {
		t.Fatal(f, err)
	}
	closedProbe(t, r, w)
}

// A reply refused by the memory budget does not keep its descriptor.
func TestRefusedReplyClosesDescriptor(t *testing.T) {
	c := dialT(t, startServer(t))
	r, err := c.sessionNow().newRequest(peerIs(0), nil, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	n := c.budget.limit - c.Stats().BufferedBytes
	if !c.reserve(int(n)) {
		t.Fatal("cannot fill the budget")
	}
	defer c.budget.give(int(n))
	pr, pw := pipeT(t)
	defer pw.Close()
	r.push(&message{fd: pr})
	if err := pr.Close(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("descriptor left open (%v)", err)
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

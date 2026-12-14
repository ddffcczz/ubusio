//go:build unix

package ubusio

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// Nothing of an old session reaches the new one, even when ubusd reuses
// object ids and sequence numbers.
func TestNothingCrossesSessions(t *testing.T) {
	dir, err := os.MkdirTemp("", "ubusiotwo")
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
	const objID = 5000
	type conn struct {
		nc   net.Conn
		msgs chan header
	}
	conns := make(chan conn, 4)
	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			nc.Write(frameOf(msgHello, 0, 9, func(*msgBuilder) {}))
			cn := conn{nc, make(chan header, 64)}
			conns <- cn
			go func() {
				var hb [frameHeaderLen]byte
				for {
					h, _, err := readFrame(nc, hb[:], 1<<20)
					if err != nil {
						close(cn.msgs)
						return
					}
					if h.typ == msgAddObject { // always the same id
						nc.Write(frameOf(msgData, h.seq, 0, func(m *msgBuilder) { m.u32(attrObjID, objID) }))
						nc.Write(frameOf(msgStatus, h.seq, 0, func(m *msgBuilder) { m.u32(attrStatus, 0) }))
						continue
					}
					cn.msgs <- h
				}
			}()
		}
	}()
	ctx := ctxT(t)
	accepted := make(chan conn, 1)
	go func() { accepted <- <-conns }()
	c, err := Dial(ctx, WithSocketPath(path), WithReconnect(func(int) time.Duration { return 10 * time.Millisecond }))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	first := <-accepted
	held := make(chan *Request, 2)
	if _, err := c.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(_ context.Context, r *Request) error {
		r.Defer()
		held <- r
		return nil
	}}}); err != nil {
		t.Fatal(err)
	}
	invoke := func(cn conn, seq uint16) {
		cn.nc.Write(frameOf(msgInvoke, seq, 77, func(m *msgBuilder) {
			m.u32(attrObjID, objID)
			m.str(attrMethod, "m")
			m.nested(attrData, func(b []byte) ([]byte, error) { return b, nil })
		}))
	}
	invoke(first, 7)
	old := <-held
	pending := make(chan error, 1)
	go func() { _, err := c.CallID(ctx, 12345, "m", nil); pending <- err }()
	req := <-first.msgs
	first.nc.Close()
	second := <-conns
	if err := recvErr(t, pending, "request of the old session"); !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("got %v", err)
	}
	waitFor(t, func() bool { return c.ID() != 0 })
	// The daemon reuses the sequence number of the lost request.
	second.nc.Write(frameOf(msgStatus, req.seq, 12345, func(m *msgBuilder) { m.u32(attrStatus, 0) }))
	// The old handler completes: nothing may appear on the new session.
	if err := old.Reply(map[string]any{"x": int32(1)}); err == nil {
		t.Fatal("reply of the old session succeeded")
	}
	if err := old.Complete(nil); err == nil {
		t.Fatal("completion of the old session succeeded")
	}
	select {
	case h := <-second.msgs:
		t.Fatalf("message on the new session: type %d seq %d", h.typ, h.seq)
	case <-time.After(100 * time.Millisecond):
	}
	// Same object id, new session: the new request is served on it.
	invoke(second, 7)
	r := <-held
	if err := r.Complete(nil); err != nil {
		t.Fatal(err)
	}
	if h := <-second.msgs; h.typ != msgStatus || h.seq != 7 {
		t.Fatalf("%+v", h)
	}
}

// Calls and notifications queued when their session ends never start.
func TestDeadSessionWorkNotRun(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv, quickBackoff(), WithHandlerWorkers(1, 16))
	var runs, notes atomic.Int32
	started := make(chan struct{}, 8)
	unblock := make(chan struct{})
	obj, err := c.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(context.Context, *Request) error {
		runs.Add(1)
		started <- struct{}{}
		<-unblock
		return nil
	}}})
	if err != nil {
		t.Fatal(err)
	}
	pub := dialT(t, srv)
	po, err := pub.AddObject(ctx, "pub", nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Subscribe(ctx, "pub", func(context.Context, *Request) error { notes.Add(1); return nil }); err != nil {
		t.Fatal(err)
	}
	waitFor(t, po.HasSubscribers)
	p := newRawPeer(t, srv)
	body := rawAttrs(nil).u32(attrObjID, obj.ID()).str(attrMethod, "m").raw(attrData, nil)
	p.send(msgInvoke, 1, obj.ID(), body)
	await(t, started, "handler")
	p.send(msgInvoke, 2, obj.ID(), body)
	p.send(msgInvoke, 3, obj.ID(), body)
	if err := po.Notify(ctx, "n", nil); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return c.Stats().BufferedBytes >= 3*msgOverhead })
	old := c.sessionNow()
	srv.DropClients()
	waitFor(t, func() bool { return old != c.sessionNow() && c.ID() != 0 })
	// Released at once, while the worker is still busy: only the running
	// call holds budget and nothing waits in the queue.
	waitFor(t, func() bool {
		obj.pmu.Lock()
		defer obj.pmu.Unlock()
		// The one job left drains the subscriber's emptied queue.
		return len(obj.pending) == 0 && len(c.worker.jobs) == 1 && c.Stats().BufferedBytes <= msgOverhead
	})
	close(unblock)
	waitFor(t, func() bool { return c.worker.work.idle() && c.Stats().BufferedBytes == 0 })
	if d := c.Stats(); d.DroppedNotifications != 1 || d.DroppedReplies != 3 { // 2 discarded, 1 of the running call
		t.Fatalf("lost work not counted: %+v", d)
	}
	if runs.Load() != 1 || notes.Load() != 0 {
		t.Fatalf("started on a dead session: %d calls, %d notifications", runs.Load()-1, notes.Load())
	}
}

// What the reader of another session reports does not touch the current
// one.
func TestOtherSessionsIgnored(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv)
	o, err := c.AddObject(ctxT(t), "svc", nil)
	if err != nil {
		t.Fatal(err)
	}
	other := newSession(c, nil)
	c.lost(other, ErrConnectionLost)
	if c.ID() == 0 {
		t.Fatal("the end of another session took the link down")
	}
	if c.reg.lookup(other, o.ID()) != nil {
		t.Fatal("a request of another session was routed")
	}
}

// Only the peer a request was sent to can answer it late.
func TestLateReplyFromOtherPeerIgnored(t *testing.T) {
	c := dialT(t, startServer(t))
	s := c.sessionNow()
	var seen atomic.Int32
	r, err := s.newRequest(peerIs(0), func(*session, *message) { seen.Add(1) }, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	s.removeRequest(r, false)
	s.deliver(&message{header: header{typ: msgData, seq: r.seq, peer: 5}}, nil)
	if seen.Load() != 0 {
		t.Fatal("answer of another peer accepted")
	}
	s.deliver(&message{header: header{typ: msgData, seq: r.seq}}, nil)
	if seen.Load() != 1 {
		t.Fatal("late answer ignored")
	}
}

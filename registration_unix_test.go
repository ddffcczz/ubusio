//go:build unix

package ubusio

import (
	"context"
	"errors"
	"net"
	"testing"
)

// Object.Remove honours its context while queued calls are being refused
// and the daemon does not read.
func TestRemoveHonoursContext(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	c := dialT(t, srv, WithHandlerWorkers(1, 8))
	other := dialT(t, srv)
	obj, started, release := heldObject(t, c, "svc")
	id := obj.ID()
	go other.CallID(ctx, id, "m", nil)
	await(t, started, "handler")
	go other.CallID(ctx, id, "m", nil)
	waitFor(t, func() bool { return c.Stats().BufferedBytes > 256 })
	resume, _ := blockWrites(t, srv, c)
	dead, cancel := context.WithCancel(ctx)
	cancel()
	var err error
	within(t, quick, "Remove with a cancelled context", func() { err = obj.Remove(dead) })
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	resume()
	release()
}

// A refused add_object leaves no route to the id that came before the
// refusal.
func TestRefusedAddObjectUnbound(t *testing.T) {
	path := evilServer(t, func(nc *net.UnixConn) {
		var hb [frameHeaderLen]byte
		h, _, err := readFrame(nc, hb[:], 1<<20)
		if err != nil {
			return
		}
		nc.Write(frameOf(msgData, h.seq, h.peer, func(m *msgBuilder) { m.u32(attrObjID, 777) }))
		nc.Write(frameOf(msgStatus, h.seq, h.peer, func(m *msgBuilder) { m.u32(attrStatus, uint32(StatusInvalidArgument)) }))
		readFrame(nc, hb[:], 1<<20) // until the client leaves
	})
	c, err := Dial(ctxT(t), WithSocketPath(path))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.AddObject(ctxT(t), "svc", nil); !errors.Is(err, StatusInvalidArgument) {
		t.Fatal(err)
	}
	c.reg.mu.Lock()
	defer c.reg.mu.Unlock()
	if r, ok := c.reg.byID[777]; ok {
		t.Fatalf("still routed to %T", r)
	}
}

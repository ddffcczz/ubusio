package ubusio

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"
)

func TestStaleSequenceQuarantine(t *testing.T) {
	s := newSession(&Conn{}, nil)
	r, err := s.newRequest(peerIs(0), nil, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	seq := r.seq
	s.removeRequest(r, false)
	s.mu.Lock()
	busy := s.busy(seq)
	s.mu.Unlock()
	if !busy {
		t.Fatal("abandoned sequence number reusable at once")
	}
	r2, _ := s.newRequest(peerIs(0), nil, time.Time{})
	s.removeRequest(r2, true)
	s.mu.Lock()
	busy = s.busy(r2.seq)
	s.mu.Unlock()
	if busy {
		t.Fatal("completed sequence number quarantined")
	}
}

// A session runs over any connection; descriptors need a unix socket.
func TestSessionOverPipe(t *testing.T) {
	n := newPipeNet(t)
	server := dialPipeT(t, n, quickBackoff())
	caller := dialPipeT(t, n)
	ctx := ctxT(t)
	if _, err := server.AddObject(ctx, "svc", []Method{{Name: "m", Handler: func(context.Context, *Request) error { return nil }}}); err != nil {
		t.Fatal(err)
	}
	if _, err := caller.Call(ctx, "svc", "m", nil); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, _, err := caller.CallFD(ctx, "svc", "m", nil, f); !errors.Is(err, ErrFDUnsupported) {
		t.Fatalf("send with a descriptor over a pipe: %v", err)
	}

	n.stopServer()
	waitFor(t, func() bool { return server.ID() == 0 })
	n.startServer()
	waitFor(t, func() bool { return server.ID() != 0 })
}

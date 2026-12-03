//go:build unix

package ubusio

import (
	"bytes"
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
)

// request is an invocation read by a hand-written daemon.
type rawRequest struct {
	nc   *net.UnixConn
	seq  uint16
	peer uint32
}

func readRequest(t *testing.T, nc *net.UnixConn) (rawRequest, bool) {
	var hb [frameHeaderLen]byte
	h, _, err := readFrame(nc, hb[:], DefaultMaxMessageSize)
	return rawRequest{nc, h.seq, h.peer}, err == nil
}

func (r rawRequest) data(n int) []byte {
	b, _ := blobmsg.Marshal(blobmsg.Table{{Name: "n", Value: int32(n)}})
	return frameOf(msgData, r.seq, r.peer, func(m *msgBuilder) {
		m.u32(attrObjID, r.peer)
		m.buf = append(m.buf, rawAttrs(nil).raw(attrData, b)...)
	})
}

func (r rawRequest) done() []byte {
	return frameOf(msgStatus, r.seq, r.peer, func(m *msgBuilder) {
		m.u32(attrObjID, r.peer)
		m.u32(attrStatus, 0)
	})
}

// send writes everything with one system call.
func (r rawRequest) send(b ...[]byte) { r.nc.Write(bytes.Join(b, nil)) }

// CallEach gets each reply as soon as it is complete: also when the same
// receive brought the start of the next one, and without waiting for the
// status.
func TestCallEachNotHeldByBuffering(t *testing.T) {
	got := make(chan int, 1024)
	step := make(chan struct{})
	path := evilServer(t, func(nc *net.UnixConn) {
		inv, ok := readRequest(t, nc)
		if !ok {
			return
		}
		inv.send(inv.data(1))
		<-step
		f2, f3 := inv.data(2), inv.data(3)
		inv.send(f2, f3[:7]) // part of a header
		<-step
		f4 := inv.data(4)
		inv.send(f3[7:], f4[:frameHeaderLen+3]) // part of a body
		<-step
		burst := [][]byte{f4[frameHeaderLen+3:]}
		for n := 5; n < 400; n++ {
			burst = append(burst, inv.data(n))
		}
		inv.send(append(burst, inv.done())...)
		<-step
	})
	c, err := Dial(ctxT(t), WithSocketPath(path))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	defer close(step)
	res := make(chan error, 1)
	go func() {
		res <- c.CallIDEach(ctxT(t), 5, "m", nil, func(tb blobmsg.Table) error {
			n, _ := tb.Int("n")
			got <- int(n)
			return nil
		})
	}()
	expect := func(n int) {
		t.Helper()
		select {
		case v := <-got:
			if v != n {
				t.Fatalf("reply %d, want %d", v, n)
			}
		case <-time.After(quick):
			t.Fatalf("reply %d held back", n)
		}
	}
	expect(1)
	step <- struct{}{}
	expect(2)
	step <- struct{}{}
	expect(3)
	step <- struct{}{}
	for n := 4; n < 400; n++ {
		expect(n)
	}
	if err := recvErr(t, res, "call"); err != nil {
		t.Fatal(err)
	}
}

// A call that takes one reply is woken for a second one at once, still
// ends on time when the status never comes, and succeeds when it comes
// late.
func TestSingleReplyWakeups(t *testing.T) {
	path := evilServer(t, func(nc *net.UnixConn) {
		// Two replies and no status.
		inv, ok := readRequest(t, nc)
		if !ok {
			return
		}
		inv.send(inv.data(1))
		time.Sleep(50 * time.Millisecond)
		inv.send(inv.data(2))
		// One reply and no status.
		if inv, ok = readRequest(t, nc); !ok {
			return
		}
		inv.send(inv.data(1))
		// The status comes later.
		if inv, ok = readRequest(t, nc); !ok {
			return
		}
		inv.send(inv.data(3))
		time.Sleep(50 * time.Millisecond)
		inv.send(inv.done())
		readRequest(t, nc) // wait for the client to leave
	})
	c, err := Dial(ctxT(t), WithSocketPath(path))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	call := func(ctx context.Context) (blobmsg.Table, error) {
		return c.CallID(ctx, 5, "m", nil)
	}
	start := time.Now()
	if _, err := call(ctxT(t)); !errors.Is(err, ErrMultipleReplies) || time.Since(start) > quick {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if _, err := call(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	r, err := call(ctxT(t))
	if n, _ := r.Int("n"); err != nil || n != 3 {
		t.Fatal(r, err)
	}
	if n := c.Stats().BufferedBytes; n != 0 {
		t.Fatal("budget left taken:", n)
	}
}

package ubusio

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
	"github.com/ddffcczz/ubusio/internal/blob"
	"github.com/ddffcczz/ubusio/internal/fakeubusd"
)

// startServer starts a fake ubusd on a short socket path (macOS limits
// unix socket paths to 104 bytes, too short for t.TempDir()).
func startServer(t testing.TB) *fakeubusd.Server {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "ubusio")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	srv, err := fakeubusd.Listen(filepath.Join(dir, "ubus.sock"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(srv.Close)
	return srv
}

func ctxT(t testing.TB) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func dialT(t testing.TB, srv *fakeubusd.Server, opts ...Option) *Conn {
	t.Helper()
	c, err := Dial(ctxT(t), append([]Option{WithSocketPath(srv.Path())}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

// rawPeer is a minimal hand-written ubus client used to check the
// library against an independent encoding of the protocol.
type rawPeer struct {
	t   testing.TB
	nc  net.Conn
	id  uint32
	seq uint16

	mu   sync.Mutex
	msgs chan rawMsg
}

type rawMsg struct {
	typ   uint8
	seq   uint16
	peer  uint32
	attrs map[uint8][]byte
}

func newRawPeer(t testing.TB, srv *fakeubusd.Server) *rawPeer {
	t.Helper()
	nc, err := net.Dial("unix", srv.Path())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { nc.Close() })
	p := &rawPeer{t: t, nc: nc, msgs: make(chan rawMsg, 1024)}
	go p.read()
	hello := p.recv()
	if hello.typ != msgHello {
		t.Fatalf("expected hello, got %d", hello.typ)
	}
	p.id = hello.peer
	return p
}

func (p *rawPeer) read() {
	hdr := make([]byte, 12)
	for {
		if _, err := io.ReadFull(p.nc, hdr); err != nil {
			close(p.msgs)
			return
		}
		_, _, n := blob.ParseHeader(hdr[8:])
		body := make([]byte, n-4)
		if _, err := io.ReadFull(p.nc, body); err != nil {
			close(p.msgs)
			return
		}
		m := rawMsg{typ: hdr[1], seq: binary.BigEndian.Uint16(hdr[2:]), peer: binary.BigEndian.Uint32(hdr[4:]), attrs: map[uint8][]byte{}}
		blob.Walk(body, func(a blob.Attr) error { m.attrs[a.ID] = a.Data; return nil })
		p.msgs <- m
	}
}

func (p *rawPeer) recv() rawMsg {
	p.t.Helper()
	select {
	case m, ok := <-p.msgs:
		if !ok {
			p.t.Fatal("raw peer: connection closed")
		}
		return m
	case <-time.After(5 * time.Second):
		p.t.Fatal("raw peer: timeout")
	}
	return rawMsg{}
}

type rawAttrs []byte

func (a rawAttrs) u32(id uint8, v uint32) rawAttrs {
	out, _ := blob.Append(a, id, false, binary.BigEndian.AppendUint32(nil, v))
	return out
}

func (a rawAttrs) str(id uint8, v string) rawAttrs {
	out, _ := blob.Append(a, id, false, append([]byte(v), 0))
	return out
}

func (a rawAttrs) raw(id uint8, v []byte) rawAttrs {
	out, _ := blob.Append(a, id, false, v)
	return out
}

func (p *rawPeer) send(typ uint8, seq uint16, peer uint32, body rawAttrs) {
	p.t.Helper()
	f := make([]byte, 12, 12+len(body))
	f[1] = typ
	binary.BigEndian.PutUint16(f[2:], seq)
	binary.BigEndian.PutUint32(f[4:], peer)
	blob.PutHeader(f[8:], 0, false, 4+len(body))
	// Write errors are ignored: peers often keep streaming after the
	// test has its answer and closed the connection.
	p.nc.Write(append(f, body...))
}

// addObject registers path with one method "m" taking an int32 "n" and
// returns the object id.
func (p *rawPeer) addObject(path string) uint32 {
	p.t.Helper()
	sig, _ := blobmsg.Marshal(blobmsg.Table{{Name: "m", Value: blobmsg.Table{{Name: "n", Value: int32(blobmsg.TypeInt32)}}}})
	p.seq++
	p.send(msgAddObject, p.seq, 0, rawAttrs(nil).str(attrObjPath, path).raw(attrSignature, sig))
	d := p.recv()
	st := p.recv()
	if d.typ != msgData || st.typ != msgStatus || binary.BigEndian.Uint32(st.attrs[attrStatus]) != 0 {
		p.t.Fatalf("add object failed")
	}
	return binary.BigEndian.Uint32(d.attrs[attrObjID])
}

func (p *rawPeer) replyData(inv rawMsg, data blobmsg.Table) {
	b, _ := blobmsg.Marshal(data)
	p.send(msgData, inv.seq, inv.peer, rawAttrs(nil).u32(attrObjID, binary.BigEndian.Uint32(inv.attrs[attrObjID])).raw(attrData, b))
}

func (p *rawPeer) replyStatus(inv rawMsg, st Status) {
	p.send(msgStatus, inv.seq, inv.peer, rawAttrs(nil).u32(attrObjID, binary.BigEndian.Uint32(inv.attrs[attrObjID])).u32(attrStatus, uint32(st)))
}

func cstrAttr(b []byte) string {
	if len(b) > 0 && b[len(b)-1] == 0 {
		return string(b[:len(b)-1])
	}
	return string(b)
}

func settle() { time.Sleep(250 * time.Millisecond) }

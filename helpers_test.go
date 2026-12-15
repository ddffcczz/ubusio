package ubusio

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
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
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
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
	return newRawPeerOn(t, nc)
}

// newRawPeerPipe is newRawPeer over memory.
func newRawPeerPipe(t testing.TB, srv *fakeubusd.Server) *rawPeer {
	t.Helper()
	return newRawPeerOn(t, srv.Pipe())
}

func newRawPeerOn(t testing.TB, nc net.Conn) *rawPeer {
	t.Helper()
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

// withHooks installs test hooks.
func withHooks(h testHooks) Option { return func(o *options) { o.hooks = h } }

// quick is the upper bound for things that must not wait for anything.
const quick = 3 * time.Second

func recvErr(t testing.TB, ch <-chan error, what string) error {
	t.Helper()
	select {
	case err := <-ch:
		return err
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not return", what)
		return nil
	}
}

func pending(t testing.TB, ch <-chan error, what string) {
	t.Helper()
	select {
	case err := <-ch:
		t.Fatalf("%s returned early: %v", what, err)
	case <-time.After(150 * time.Millisecond):
	}
}

func quickBackoff() Option {
	return WithReconnect(func(int) time.Duration { return 10 * time.Millisecond })
}

func noopHandler(context.Context, *Request) error { return nil }

func start(f func() error) <-chan error {
	ch := make(chan error, 1)
	go func() { ch <- f() }()
	return ch
}

const testTimeout = 300 * time.Millisecond

// wantDefaultTimeout runs f and expects it to fail with the default
// request timeout: not before it, and not much later.
func wantDefaultTimeout(t *testing.T, f func() error) {
	t.Helper()
	start := time.Now()
	err := f()
	d := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) || d < testTimeout || d > testTimeout+quick {
		t.Errorf("got %v after %v", err, d)
	}
}

var errPipeNetDown = errors.New("pipe network: connection refused")

// pipeNet is an in-memory network with at most one ubusd on it.
type pipeNet struct {
	mu  sync.Mutex
	srv *fakeubusd.Server
}

// newPipeNet creates a network with a running ubusd. The network and its
// servers belong to the caller's synctest bubble, if there is one.
func newPipeNet(t testing.TB) *pipeNet {
	t.Helper()
	n := &pipeNet{}
	n.startServer()
	t.Cleanup(n.stopServer)
	return n
}

func (n *pipeNet) server() *fakeubusd.Server {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.srv
}

// startServer puts a new ubusd on the network, without the state of the
// previous one.
func (n *pipeNet) startServer() *fakeubusd.Server {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.srv = fakeubusd.New()
	return n.srv
}

// restart replaces ubusd with a new one without the state of the old one,
// whose clients are disconnected.
func (n *pipeNet) restart() *fakeubusd.Server {
	n.stopServer()
	return n.startServer()
}

// restartRefusing is restart with the new ubusd dropping every connection
// until admit, so that the test can prepare it first.
func (n *pipeNet) restartRefusing() (srv *fakeubusd.Server, admit func()) {
	srv = n.restart()
	srv.SetRefuse(true)
	return srv, func() { srv.SetRefuse(false) }
}

// restartWithSquatter is restart with another client publishing path
// before the clients of the old ubusd come back.
func (n *pipeNet) restartWithSquatter(t testing.TB, path string) (srv *fakeubusd.Server, squatter *Conn) {
	t.Helper()
	srv = n.restart()
	squatter = dialPipeT(t, n)
	if _, err := squatter.AddObject(ctxT(t), path, nil); err != nil {
		t.Fatal(err)
	}
	return srv, squatter
}

// stopServer takes ubusd down: its clients are disconnected and dialing
// is refused until startServer.
func (n *pipeNet) stopServer() {
	n.mu.Lock()
	srv := n.srv
	n.srv = nil
	n.mu.Unlock()
	if srv != nil {
		srv.Close()
	}
}

func (n *pipeNet) dial(context.Context) (net.Conn, error) {
	srv := n.server()
	if srv == nil {
		return nil, errPipeNetDown
	}
	return srv.Pipe(), nil
}

// withDial makes the connection use dial instead of the socket; it keeps
// the other hooks, so it goes after withHooks.
func withDial(dial func(context.Context) (net.Conn, error)) Option {
	return func(o *options) { o.hooks.dial = dial }
}

// dialPipeT connects to the ubusd of n over memory.
func dialPipeT(t testing.TB, n *pipeNet, opts ...Option) *Conn {
	t.Helper()
	c, err := Dial(ctxT(t), append(opts, withDial(n.dial))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

// stall stops the daemon from reading c's next messages. The read already
// waiting takes one more message, which a lookup provides.
func stall(t testing.TB, srv *fakeubusd.Server, c *Conn) (resume func()) {
	t.Helper()
	resume = srv.PauseRead()
	t.Cleanup(resume)
	c.Lookup(ctxT(t), "none")
	return resume
}

func draining(c *Conn) bool { return c.draining() }

func waitFor(t testing.TB, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func requireSettled(t testing.TB, cond func() bool, what string) {
	t.Helper()
	synctest.Wait()
	if !cond() {
		t.Fatal(what)
	}
}

func requireDraining(t testing.TB, c *Conn) {
	t.Helper()
	requireSettled(t, func() bool { return draining(c) }, "Shutdown did not start draining")
}

func await(t testing.TB, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s did not happen", what)
	}
}

// heldObject publishes an object whose method "m" blocks until release
// is closed; started receives once per invocation.
func heldObject(t testing.TB, c *Conn, path string) (obj *Object, started chan struct{}, release func()) {
	t.Helper()
	started = make(chan struct{}, 64)
	ch := make(chan struct{})
	var released atomic.Bool
	release = func() {
		if !released.Swap(true) {
			close(ch)
		}
	}
	t.Cleanup(release)
	obj, err := c.AddObject(ctxT(t), path, []Method{{Name: "m", Handler: func(context.Context, *Request) error {
		started <- struct{}{}
		<-ch
		return nil
	}}})
	if err != nil {
		t.Fatal(err)
	}
	return obj, started, release
}

func shutdownAsync(c *Conn, ctx context.Context) chan error {
	ch := make(chan error, 1)
	go func() { ch <- c.Shutdown(ctx) }()
	return ch
}

func (c *Conn) sessionNow() *session {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sess
}

func shortCtx(t testing.TB, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

// transitionHang is where a user handler of these tests hangs, so that its
// goroutine can be told from the library's own.
//
//go:noinline
func transitionHang(release <-chan struct{}) { <-release }

// goroutines splits the goroutines running library code into those inside
// a hanging user handler and the library's own.
func goroutines() (hung, own []string) {
	for _, g := range libraryGoroutines() {
		if strings.Contains(g, "ubusio.transitionHang") {
			hung = append(hung, g)
		} else {
			own = append(own, g)
		}
	}
	return hung, own
}

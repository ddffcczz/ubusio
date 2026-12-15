// Package fakeubusd is an in-process stand-in for ubusd used by unit
// tests on hosts where the real daemon is not available. It implements
// the observable protocol behaviour of ubusd (lookup, invoke forwarding,
// objects, events, subscriptions, size and queue limits) but no ACLs.
// The compatibility test bench runs the same scenarios against the real
// daemon.
package fakeubusd

import (
	"encoding/binary"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
	"github.com/ddffcczz/ubusio/internal/blob"
)

const (
	msgHello        = 0
	msgStatus       = 1
	msgData         = 2
	msgPing         = 3
	msgLookup       = 4
	msgInvoke       = 5
	msgAddObject    = 6
	msgRemoveObject = 7
	msgSubscribe    = 8
	msgUnsubscribe  = 9
	msgNotify       = 10
	msgMonitor      = 11

	attrStatus      = 1
	attrObjPath     = 2
	attrObjID       = 3
	attrMethod      = 4
	attrObjType     = 5
	attrSignature   = 6
	attrData        = 7
	attrTarget      = 8
	attrActive      = 9
	attrNoReply     = 10
	attrSubscribers = 11
	attrUser        = 12
	attrGroup       = 13

	stInvalidCommand   = 1
	stMethodNotFound   = 3
	stInvalidArgument  = 2
	stNotFound         = 4
	stPermissionDenied = 6

	eventObjectID   = 1
	monitorObjectID = 3
	systemMax       = 1024

	// MaxMsgLen mirrors the default UBUS_MAX_MSGLEN.
	MaxMsgLen = 1 << 20
)

// Server is a fake ubusd listening on a unix socket or serving in-memory
// connections.
type Server struct {
	// txQueueLimit is the per-client output queue limit in bytes;
	// messages beyond it are dropped silently, like ubusd does.
	txQueueLimit atomic.Int64
	// User and Group are reported as the caller identity in forwarded
	// invocations when non-empty.
	User, Group string
	// nonRoot makes the monitor object refuse clients, like ubusd does
	// for clients that are not root.
	nonRoot atomic.Bool
	// monitorDelay delays the reply to the monitor object's methods
	// (nanoseconds), after the registration took effect.
	monitorDelay atomic.Int64

	dials   atomic.Int64
	refuse  atomic.Bool
	ops     []string         // guarded by mu
	holds   map[string]*hold // guarded by mu
	pauseMu sync.Mutex
	paused  chan struct{} // non-nil while reading is paused

	ln   net.Listener
	path string

	mu       sync.Mutex
	clients  map[uint32]*client
	objects  map[uint32]*object
	paths    map[string]*object
	types    map[uint32][]byte
	patterns []*pattern
	eventSeq uint16
	monitors []*monitor
	monMu    sync.Mutex
	wg       sync.WaitGroup
	closed   bool
}

type client struct {
	srv  *Server
	id   uint32
	nc   net.Conn
	mu   sync.Mutex
	cond *sync.Cond
	txq  []txItem
	txl  int
	dead bool
}

// monitor is a client that enabled monitoring; seq is the counter ubusd
// keeps per monitor and puts into the header of every report.
type monitor struct {
	c   *client
	seq uint16
}

// txItem is a queued frame with the descriptor to send with it (ubusd
// passes at most one, attached to the first bytes of the message).
type txItem struct {
	f  []byte
	fd *os.File
}

// fdBox holds a descriptor received with a message until a handler
// takes it; whatever is left is closed after the message was handled.
type fdBox struct{ f *os.File }

func (b *fdBox) take() *os.File {
	f := b.f
	b.f = nil
	return f
}

func (b *fdBox) close() {
	if f := b.take(); f != nil {
		f.Close()
	}
}

type object struct {
	id          uint32
	path        string
	typeID      uint32
	owner       *client
	subscribers []*object // objects subscribed to this one
	targets     []*object // objects this one is subscribed to
	invokeSeq   uint16
}

type pattern struct {
	obj     *object
	key     string
	partial bool
}

// Listen starts a server on the unix socket path.
func Listen(path string) (*Server, error) {
	ln, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	s := New()
	s.ln = ln
	s.path = path
	s.wg.Go(s.accept)
	return s, nil
}

// New creates a server without a listener; clients connect with Pipe.
func New() *Server {
	s := &Server{
		clients: map[uint32]*client{},
		objects: map[uint32]*object{},
		paths:   map[string]*object{},
		types:   map[uint32][]byte{},
	}
	s.txQueueLimit.Store(MaxMsgLen)
	s.objects[eventObjectID] = &object{id: eventObjectID}
	return s
}

// Pipe connects an in-memory client: the server end is served here, the
// other end is returned. Descriptors cannot be passed over it.
func (s *Server) Pipe() net.Conn {
	serverEnd, clientEnd := net.Pipe()
	s.serveConn(serverEnd)
	return clientEnd
}

// SetTxQueueLimit sets the per-client output queue limit in bytes.
func (s *Server) SetTxQueueLimit(n int) { s.txQueueLimit.Store(int64(n)) }

// SetNonRoot makes the monitor object refuse clients, like ubusd does
// for clients that are not root.
func (s *Server) SetNonRoot(v bool) { s.nonRoot.Store(v) }

// SetMonitorReplyDelay delays the status reply of monitor add/remove,
// after the registration took effect.
func (s *Server) SetMonitorReplyDelay(d time.Duration) { s.monitorDelay.Store(int64(d)) }

// MonitorCount returns the number of clients with monitoring enabled.
func (s *Server) MonitorCount() int {
	s.monMu.Lock()
	defer s.monMu.Unlock()
	return len(s.monitors)
}

// hold keeps back the answers of a held method.
type hold struct {
	queued []func()
	seen   chan struct{}
}

// addObjectHold is the Hold name for the status of a successful
// add_object; its data reply is still sent at once.
const addObjectHold = "add_object"

// pingHold is the Hold name for the whole answer to a ping.
const pingHold = "ping"

// subscribeHold and unsubscribeHold are the Hold names for the status of
// a successful subscribe or unsubscribe, which takes effect at once.
const (
	subscribeHold   = "subscribe"
	unsubscribeHold = "unsubscribe"
)

// Hold keeps back the daemon's answer (for the built-in objects, whose
// effect still happens at once) or the forwarding (for published objects)
// of every following invocation of method. seen is closed when the first
// one arrived; release sends what was kept back and ends the hold.
func (s *Server) Hold(method string) (seen <-chan struct{}, release func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.holds == nil {
		s.holds = map[string]*hold{}
	}
	h := &hold{seen: make(chan struct{})}
	s.holds[method] = h
	return h.seen, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.holds[method] == h {
			delete(s.holds, method)
		}
		for _, f := range h.queued {
			f()
		}
		h.queued = nil
	}
}

// answer runs f, or keeps it back while method is held; s.mu held.
func (s *Server) answer(method string, f func()) {
	if h := s.holds[method]; h != nil {
		if len(h.queued) == 0 {
			close(h.seen)
		}
		h.queued = append(h.queued, f)
		return
	}
	f()
}

// DialCount returns the number of connections accepted so far.
func (s *Server) DialCount() int { return int(s.dials.Load()) }

// SetRefuse makes the server close new connections without greeting them.
func (s *Server) SetRefuse(v bool) { s.refuse.Store(v) }

// OpsLog returns the messages handled so far, one string per message:
// "<type> <seq>" followed by the method for invocations.
func (s *Server) OpsLog() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.ops...)
}

// PauseRead stops reading from all clients until resume is called, so
// that their writes eventually block.
func (s *Server) PauseRead() (resume func()) {
	s.pauseMu.Lock()
	ch := make(chan struct{})
	s.paused = ch
	s.pauseMu.Unlock()
	return sync.OnceFunc(func() {
		s.pauseMu.Lock()
		if s.paused == ch {
			s.paused = nil
		}
		s.pauseMu.Unlock()
		close(ch)
	})
}

func (s *Server) waitResume() {
	s.pauseMu.Lock()
	ch := s.paused
	s.pauseMu.Unlock()
	if ch != nil {
		<-ch
	}
}

// DropClients disconnects every client; the server keeps accepting.
func (s *Server) DropClients() {
	s.mu.Lock()
	cls := make([]*client, 0, len(s.clients))
	for _, c := range s.clients {
		cls = append(cls, c)
	}
	s.mu.Unlock()
	for _, c := range cls {
		c.kill()
	}
}

// Path returns the socket path.
func (s *Server) Path() string { return s.path }

// Close stops the server and disconnects every client.
func (s *Server) Close() {
	s.pauseMu.Lock()
	if s.paused != nil {
		close(s.paused) // resume would close it again: only used on shutdown
		s.paused = nil
	}
	s.pauseMu.Unlock()
	s.mu.Lock()
	s.closed = true
	cls := make([]*client, 0, len(s.clients))
	for _, c := range s.clients {
		cls = append(cls, c)
	}
	s.mu.Unlock()
	if s.ln != nil {
		s.ln.Close()
	}
	for _, c := range cls {
		c.kill()
	}
	s.wg.Wait()
}

// ClientCount returns the number of connected clients.
func (s *Server) ClientCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.clients)
}

// HasPath reports whether an object is registered at path.
func (s *Server) HasPath(p string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.paths[p] != nil
}

// Subscribers returns the number of subscribers of the object at path.
func (s *Server) Subscribers(p string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if o := s.paths[p]; o != nil {
		return len(o.subscribers)
	}
	return -1
}

// PatternCount returns the number of registered event patterns.
func (s *Server) PatternCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.patterns)
}

func (s *Server) accept() {
	for {
		nc, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.serveConn(nc)
	}
}

func (s *Server) serveConn(nc net.Conn) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		nc.Close()
		return
	}
	s.dials.Add(1)
	if s.refuse.Load() {
		s.mu.Unlock()
		nc.Close()
		return
	}
	c := &client{srv: s, id: s.newID(), nc: nc}
	c.cond = sync.NewCond(&c.mu)
	s.clients[c.id] = c
	s.mu.Unlock()
	s.wg.Go(c.writer)
	s.wg.Go(c.reader)
	c.send(frame(msgHello, 0, c.id, nil))
}

// newID returns an unused random id; s.mu must be held.
func (s *Server) newID() uint32 {
	for {
		id := rand.Uint32()
		if id < systemMax {
			continue
		}
		if s.clients[id] != nil || s.objects[id] != nil || s.types[id] != nil {
			continue
		}
		return id
	}
}

func (c *client) send(f []byte) { c.sendFD(f, nil) }

// sendFD queues f; fd (nil for none) is passed with it and closed after
// sending, or when the frame is dropped.
func (c *client) sendFD(f []byte, fd *os.File) {
	c.srv.report(c, f[1], binary.BigEndian.Uint16(f[2:]), binary.BigEndian.Uint32(f[4:]), f[12:], true)
	c.sendRawFD(f, fd)
}

// sendRaw queues a frame without reporting it to monitors.
func (c *client) sendRaw(f []byte) { c.sendRawFD(f, nil) }

func (c *client) sendRawFD(f []byte, fd *os.File) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.dead || int64(c.txl+len(f)) > c.srv.txQueueLimit.Load() {
		if fd != nil {
			fd.Close() // dropped silently
		}
		return
	}
	c.txq = append(c.txq, txItem{f, fd})
	c.txl += len(f)
	c.cond.Signal()
}

func (c *client) writer() {
	for {
		c.mu.Lock()
		for len(c.txq) == 0 && !c.dead {
			c.cond.Wait()
		}
		if c.dead {
			c.mu.Unlock()
			return
		}
		it := c.txq[0]
		c.txq = c.txq[1:]
		c.txl -= len(it.f)
		c.mu.Unlock()
		if err := c.write(it); err != nil {
			c.kill()
			return
		}
	}
}

func (c *client) kill() {
	c.mu.Lock()
	if c.dead {
		c.mu.Unlock()
		return
	}
	c.dead = true
	for _, it := range c.txq {
		if it.fd != nil {
			it.fd.Close()
		}
	}
	c.txq = nil
	c.cond.Broadcast()
	c.mu.Unlock()
	c.nc.Close()
}

func (c *client) reader() {
	defer c.srv.dropClient(c)
	hdr := make([]byte, 12)
	for {
		c.srv.waitResume()
		fd, err := c.readHeader(hdr)
		if err != nil {
			return
		}
		box := &fdBox{f: fd}
		_, _, n := blob.ParseHeader(hdr[8:])
		if n < 4 || blob.Pad(n) > MaxMsgLen {
			box.close()
			return // ubusd drops the client
		}
		body := make([]byte, n-4)
		if _, err := io.ReadFull(c.nc, body); err != nil {
			box.close()
			return
		}
		typ := hdr[1]
		seq := binary.BigEndian.Uint16(hdr[2:])
		peer := binary.BigEndian.Uint32(hdr[4:])
		attrs := map[uint8][]byte{}
		if blob.Walk(body, func(a blob.Attr) error { attrs[a.ID] = a.Data; return nil }) != nil {
			box.close()
			continue
		}
		c.srv.report(c, typ, seq, peer, body, false)
		c.srv.handle(c, typ, seq, peer, body, attrs, box)
	}
}

func (s *Server) dropClient(c *client) {
	c.kill()
	s.setMonitor(c, false)
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.clients, c.id)
	for _, o := range s.objects {
		if o.owner == c {
			s.removeObject(o)
		}
	}
}

// --- message helpers ---

type attrs []byte

func (a attrs) u32(id uint8, v uint32) attrs {
	out, _ := blob.Append(a, id, false, binary.BigEndian.AppendUint32(nil, v))
	return out
}

func (a attrs) u8(id uint8, v uint8) attrs {
	out, _ := blob.Append(a, id, false, []byte{v})
	return out
}

func (a attrs) str(id uint8, v string) attrs {
	out, _ := blob.Append(a, id, false, append([]byte(v), 0))
	return out
}

func (a attrs) raw(id uint8, v []byte) attrs {
	out, _ := blob.Append(a, id, false, v)
	return out
}

func frame(typ uint8, seq uint16, peer uint32, body attrs) []byte {
	f := make([]byte, 8, 12+len(body))
	f[1] = typ
	binary.BigEndian.PutUint16(f[2:], seq)
	binary.BigEndian.PutUint32(f[4:], peer)
	f = append(f, 0, 0, 0, 0)
	blob.PutHeader(f[8:], 0, false, 4+len(body))
	return append(f, body...)
}

func u32(b []byte) (uint32, bool) {
	if len(b) != 4 {
		return 0, false
	}
	return binary.BigEndian.Uint32(b), true
}

func cstr(b []byte) string {
	if i := strings.IndexByte(string(b), 0); i >= 0 {
		return string(b[:i])
	}
	return string(b)
}

func status(c *client, seq uint16, peer uint32, st uint32) {
	c.send(frame(msgStatus, seq, peer, attrs(nil).u32(attrStatus, st)))
}

// --- protocol ---

func (s *Server) handle(c *client, typ uint8, seq uint16, peer uint32, body []byte, a map[uint8][]byte, fd *fdBox) {
	s.mu.Lock()
	defer s.mu.Unlock()
	// Like ubusd, keep descriptors only of INVOKE and STATUS messages.
	defer fd.close()
	op := fmt.Sprintf("%d %d", typ, seq)
	if m, ok := a[attrMethod]; ok && typ == msgInvoke {
		op += " " + cstr(m)
	}
	s.ops = append(s.ops, op)
	var st uint32
	switch typ {
	case msgPing:
		s.answer(pingHold, func() {
			c.send(frame(msgData, seq, peer, nil))
			status(c, seq, peer, 0)
		})
		return
	case msgLookup:
		st = s.lookup(c, seq, peer, a)
	case msgAddObject:
		st = s.addObject(c, seq, peer, a)
		if st == 0 {
			s.answer(addObjectHold, func() { status(c, seq, peer, 0) })
			return
		}
	case msgRemoveObject:
		st = s.handleRemove(c, seq, peer, a)
	case msgInvoke:
		st = s.invoke(c, seq, peer, a, fd)
		if st == 0 {
			return
		}
	case msgStatus, msgData:
		s.response(c, typ, seq, peer, body, a, fd)
		return
	case msgSubscribe:
		st = s.subscribe(c, a)
		if st == 0 {
			s.answer(subscribeHold, func() { status(c, seq, peer, 0) })
			return
		}
	case msgUnsubscribe:
		st = s.unsubscribe(c, a)
		if st == 0 {
			s.answer(unsubscribeHold, func() { status(c, seq, peer, 0) })
			return
		}
	case msgNotify:
		st = s.notify(c, seq, peer, a)
		if st == 0 {
			return
		}
	default:
		st = stInvalidCommand
	}
	status(c, seq, peer, st)
}

func (s *Server) objData(o *object) attrs {
	b := attrs(nil).str(attrObjPath, o.path).u32(attrObjID, o.id).u32(attrObjType, o.typeID)
	return b.raw(attrSignature, s.types[o.typeID])
}

func (s *Server) lookup(c *client, seq uint16, peer uint32, a map[uint8][]byte) uint32 {
	var list []*object
	p, has := a[attrObjPath]
	switch {
	case !has:
		for _, o := range s.paths {
			list = append(list, o)
		}
	default:
		path := cstr(p)
		if path == "" {
			return stInvalidArgument
		}
		if strings.HasSuffix(path, "*") {
			prefix := path[:len(path)-1]
			for k, o := range s.paths {
				if strings.HasPrefix(k, prefix) {
					list = append(list, o)
				}
			}
			if len(list) == 0 {
				return stNotFound
			}
		} else {
			o := s.paths[path]
			if o == nil {
				return stNotFound
			}
			list = append(list, o)
		}
	}
	slices.SortFunc(list, func(a, b *object) int { return strings.Compare(a.path, b.path) })
	for _, o := range list {
		if o.typeID == 0 {
			continue
		}
		c.send(frame(msgData, seq, peer, s.objData(o)))
	}
	return 0
}

func (s *Server) addObject(c *client, seq uint16, peer uint32, a map[uint8][]byte) uint32 {
	o := &object{owner: c}
	if t, ok := a[attrObjType]; ok {
		id, _ := u32(t)
		if s.types[id] == nil {
			return stInvalidArgument
		}
		o.typeID = id
	} else if sig, ok := a[attrSignature]; ok {
		if _, err := (&blobmsg.Decoder{}).DecodeTable(sig); err != nil {
			return stInvalidArgument
		}
		o.typeID = s.newID()
		s.types[o.typeID] = append([]byte(nil), sig...)
	}
	if p, ok := a[attrObjPath]; ok {
		o.path = cstr(p)
		if o.path == "" || s.paths[o.path] != nil {
			return stInvalidArgument
		}
	}
	o.id = s.newID()
	s.objects[o.id] = o
	reply := attrs(nil).u32(attrObjID, o.id)
	if _, ok := a[attrSignature]; ok && o.typeID != 0 {
		reply = reply.u32(attrObjType, o.typeID)
	}
	c.send(frame(msgData, seq, peer, reply))
	if o.path != "" {
		s.paths[o.path] = o
		s.objectEvent(o, "ubus.object.add")
	}
	return 0
}

func (s *Server) handleRemove(c *client, seq uint16, peer uint32, a map[uint8][]byte) uint32 {
	id, ok := u32(a[attrObjID])
	if !ok {
		return stInvalidArgument
	}
	o := s.objects[id]
	if o == nil || o.owner == nil {
		return stNotFound
	}
	if o.owner != c {
		return stPermissionDenied
	}
	c.send(frame(msgData, seq, peer, attrs(nil).u32(attrObjID, o.id)))
	s.removeObject(o)
	return 0
}

func (s *Server) removeObject(o *object) {
	if s.objects[o.id] != o {
		return
	}
	delete(s.objects, o.id)
	for _, sub := range append([]*object(nil), o.subscribers...) {
		sub.invokeSeq++
		sub.owner.send(frame(msgUnsubscribe, sub.invokeSeq, 0,
			attrs(nil).u32(attrObjID, sub.id).u32(attrTarget, o.id)))
		s.unlink(sub, o)
	}
	for _, t := range append([]*object(nil), o.targets...) {
		s.unlink(o, t)
	}
	kept := s.patterns[:0]
	for _, p := range s.patterns {
		if p.obj != o {
			kept = append(kept, p)
		}
	}
	s.patterns = kept
	if o.path != "" {
		delete(s.paths, o.path)
		s.objectEvent(o, "ubus.object.remove")
	}
}

func (s *Server) invoke(c *client, seq uint16, peer uint32, a map[uint8][]byte, fd *fdBox) uint32 {
	id, ok := u32(a[attrObjID])
	m, hasM := a[attrMethod]
	if !ok || !hasM {
		return stInvalidArgument
	}
	method := cstr(m)
	if id == monitorObjectID {
		st := stMethodNotFound
		switch {
		case s.nonRoot.Load():
			st = stPermissionDenied
		case method == "add" || method == "remove":
			s.setMonitor(c, method == "add")
			st = 0
			if d := s.monitorDelay.Load(); d > 0 {
				// Not under s.mu: a goroutine waiting for it is not durably
				// blocked, so inside a synctest bubble the time would stop.
				s.mu.Unlock()
				time.Sleep(time.Duration(d))
				s.mu.Lock()
			}
		}
		s.answer(method, func() { status(c, seq, peer, uint32(st)) })
		return 0
	}
	if id == eventObjectID {
		data, has := a[attrData]
		if !has {
			return stInvalidArgument
		}
		var st uint32
		switch method {
		case "register":
			st = s.eventRegister(c, data)
		case "send":
			st = s.eventSend(c, data)
		default:
			st = stInvalidCommand
		}
		s.answer(method, func() { status(c, seq, peer, st) })
		return 0
	}
	o := s.objects[id]
	if o == nil || o.owner == nil {
		return stNotFound
	}
	fwd := frame(msgInvoke, seq, c.id, s.invokeAttrs(o, method, a[attrData], false))
	owner, passed := o.owner, fd.take()
	s.answer(method, func() { owner.sendFD(fwd, passed) })
	return 0
}

func (s *Server) invokeAttrs(o *object, method string, data []byte, noReply bool) attrs {
	b := attrs(nil)
	if noReply {
		b = b.u8(attrNoReply, 1)
	}
	b = b.u32(attrObjID, o.id).str(attrMethod, method)
	if s.User != "" {
		b = b.str(attrUser, s.User)
	}
	if s.Group != "" {
		b = b.str(attrGroup, s.Group)
	}
	if data != nil {
		b = b.raw(attrData, data)
	}
	return b
}

func (s *Server) response(c *client, typ uint8, seq uint16, peer uint32, body []byte, a map[uint8][]byte, fd *fdBox) {
	id, ok := u32(a[attrObjID])
	if !ok {
		return
	}
	if _, has := a[attrStatus]; typ == msgStatus && !has {
		return
	}
	if _, has := a[attrData]; typ == msgData && !has {
		return
	}
	o := s.objects[id]
	if o == nil || o.owner != c {
		return
	}
	dst := s.clients[peer]
	if dst == nil {
		return
	}
	if typ != msgStatus {
		fd.close() // ubusd keeps descriptors of statuses only
	}
	dst.sendFD(frame(typ, seq, id, attrs(body)), fd.take())
}

func (s *Server) subscribe(c *client, a map[uint8][]byte) uint32 {
	id, ok1 := u32(a[attrObjID])
	tid, ok2 := u32(a[attrTarget])
	if !ok1 || !ok2 {
		return stInvalidArgument
	}
	o := s.objects[id]
	if o == nil {
		return stNotFound
	}
	if o.owner != c {
		return stInvalidArgument
	}
	t := s.objects[tid]
	if t == nil || t.owner == nil {
		return stNotFound
	}
	if t.owner == c {
		return stInvalidArgument
	}
	first := len(t.subscribers) == 0
	t.subscribers = append(t.subscribers, o)
	o.targets = append(o.targets, t)
	if first {
		s.notifyActive(t)
	}
	return 0
}

func (s *Server) unsubscribe(c *client, a map[uint8][]byte) uint32 {
	id, ok1 := u32(a[attrObjID])
	tid, ok2 := u32(a[attrTarget])
	if !ok1 || !ok2 {
		return stInvalidArgument
	}
	o := s.objects[id]
	if o == nil {
		return stNotFound
	}
	if o.owner != c {
		return stInvalidArgument
	}
	// Like ubusd: every subscribe adds an entry, an unsubscribe removes
	// one.
	for _, t := range o.targets {
		if t.id == tid {
			t.subscribers = withoutOne(t.subscribers, o)
			o.targets = withoutOne(o.targets, t)
			if len(t.subscribers) == 0 && s.objects[t.id] == t {
				s.notifyActive(t)
			}
			return 0
		}
	}
	return stNotFound
}

func (s *Server) unlink(sub, target *object) {
	target.subscribers = without(target.subscribers, sub)
	sub.targets = without(sub.targets, target)
	if len(target.subscribers) == 0 && s.objects[target.id] == target {
		s.notifyActive(target)
	}
}

func without(l []*object, o *object) []*object {
	out := l[:0]
	for _, x := range l {
		if x != o {
			out = append(out, x)
		}
	}
	return out
}

func withoutOne(l []*object, o *object) []*object {
	if i := slices.Index(l, o); i >= 0 {
		return slices.Delete(l, i, i+1)
	}
	return l
}

func (s *Server) notifyActive(t *object) {
	t.invokeSeq++
	var active uint8
	if len(t.subscribers) > 0 {
		active = 1
	}
	t.owner.send(frame(msgNotify, t.invokeSeq, 0, attrs(nil).u32(attrObjID, t.id).u8(attrActive, active)))
}

func (s *Server) notify(c *client, seq uint16, peer uint32, a map[uint8][]byte) uint32 {
	id, ok := u32(a[attrObjID])
	m, hasM := a[attrMethod]
	if !ok || !hasM {
		return stInvalidArgument
	}
	noReply := false
	if v, ok := a[attrNoReply]; ok && len(v) == 1 {
		noReply = v[0] != 0
	}
	o := s.objects[id]
	if o == nil {
		return stNotFound
	}
	if o.owner != c {
		return stPermissionDenied
	}
	if !noReply {
		var subs []byte
		for _, sub := range o.subscribers {
			subs, _ = blob.Append(subs, 0, false, binary.BigEndian.AppendUint32(nil, sub.id))
		}
		c.send(frame(msgStatus, seq, peer, attrs(nil).u32(attrObjID, o.id).raw(attrSubscribers, subs).u32(attrStatus, 0)))
	}
	for _, sub := range o.subscribers {
		sub.owner.send(frame(msgInvoke, seq, c.id, s.invokeAttrs(sub, cstr(m), a[attrData], noReply)))
	}
	return 0
}

// --- events ---

func (s *Server) eventRegister(c *client, data []byte) uint32 {
	t, err := (&blobmsg.Decoder{}).DecodeTable(data)
	if err != nil {
		return stInvalidArgument
	}
	pat, ok1 := t.String("pattern")
	oid, ok2 := t.Int("object")
	if !ok1 || !ok2 {
		return stInvalidArgument
	}
	if uint32(oid) < systemMax {
		return stPermissionDenied
	}
	o := s.objects[uint32(oid)]
	if o == nil {
		return stNotFound
	}
	if o.owner != c {
		return stPermissionDenied
	}
	if pat == "" {
		return stPermissionDenied
	}
	p := &pattern{obj: o, key: pat}
	if strings.HasSuffix(pat, "*") {
		p.partial = true
		p.key = pat[:len(pat)-1]
	}
	s.patterns = append(s.patterns, p)
	return 0
}

func (s *Server) eventSend(c *client, data []byte) uint32 {
	t, err := (&blobmsg.Decoder{}).DecodeTable(data)
	if err != nil {
		return stInvalidArgument
	}
	id, ok := t.String("id")
	d, ok2 := t.Table("data")
	if !ok || !ok2 {
		return stInvalidArgument
	}
	if strings.HasPrefix(id, "ubus.") {
		return stPermissionDenied
	}
	payload, _ := blobmsg.Marshal(d)
	s.dispatchEvent(c, id, payload)
	return 0
}

func (s *Server) objectEvent(o *object, id string) {
	payload, _ := blobmsg.Marshal(blobmsg.Table{{Name: "id", Value: int32(o.id)}, {Name: "path", Value: o.path}})
	s.dispatchEvent(nil, id, payload)
}

func (s *Server) dispatchEvent(from *client, id string, payload []byte) {
	seen := map[*object]bool{}
	for _, p := range s.patterns {
		match := id == p.key || (p.partial && strings.HasPrefix(id, p.key))
		if !match || seen[p.obj] || p.obj.owner == from {
			continue
		}
		seen[p.obj] = true
		s.eventSeq++
		p.obj.owner.send(frame(msgInvoke, s.eventSeq, 0,
			attrs(nil).u32(attrObjID, p.obj.id).str(attrMethod, id).raw(attrData, payload)))
	}
}

// --- monitor ---

func (s *Server) setMonitor(c *client, on bool) {
	s.monMu.Lock()
	defer s.monMu.Unlock()
	for i, m := range s.monitors {
		if m.c == c {
			s.monitors = append(s.monitors[:i:i], s.monitors[i+1:]...)
			break
		}
	}
	if on {
		s.monitors = append(s.monitors, &monitor{c: c})
	}
}

// report sends a monitor message about a message received from or sent
// to client c to every monitor, like ubusd_monitor_message. body is the
// attribute block of the message. The per-monitor counter advances even
// when the report is dropped by a full queue.
func (s *Server) report(c *client, typ uint8, seq uint16, peer uint32, body []byte, send bool) {
	if typ == msgMonitor {
		return
	}
	s.monMu.Lock()
	defer s.monMu.Unlock()
	if len(s.monitors) == 0 {
		return
	}
	sendByte := uint8(0)
	if send {
		sendByte = 1
	}
	// Attribute ids start at 0 here (enum ubus_monitor_attr).
	b := attrs(nil).u32(0, c.id).u32(1, peer).u8(2, sendByte).u32(3, uint32(seq)).u32(4, uint32(typ)).raw(5, body)
	for _, m := range s.monitors {
		m.seq++
		m.c.sendRaw(frame(msgMonitor, m.seq, 0, b))
	}
}

package ubusio

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"sync"
	"syscall"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
)

// Conn is a connection to ubusd. It is safe for concurrent use.
//
// A single goroutine reads from the socket and routes replies to the
// requests waiting for them; method, event and notification handlers run
// on a separate bounded worker pool and never block the reader.
type Conn struct {
	opts    options
	decoder blobmsg.Decoder

	inflight chan struct{}

	mu      sync.Mutex
	sess    *session
	closed  bool
	closeCh chan struct{}

	cacheMu sync.Mutex
	idCache map[string]uint32

	reg    registry
	worker *workerPool
	recon  reconnector
}

// Dial connects to ubusd and waits for its greeting. The context bounds
// the connection attempt only.
func Dial(ctx context.Context, opts ...Option) (*Conn, error) {
	c := newConn(opts)
	if c.opts.lazy {
		return c, nil
	}
	s, err := c.dial(ctx)
	if err != nil {
		c.shutdown()
		return nil, err
	}
	c.mu.Lock()
	c.sess = s
	c.mu.Unlock()
	return c, nil
}

func newConn(opts []Option) *Conn {
	o := defaultOptions()
	for _, f := range opts {
		f(&o)
	}
	c := &Conn{
		opts:     o,
		decoder:  blobmsg.Decoder{MaxDepth: o.maxDepth, MaxSize: o.maxMessageSize},
		inflight: make(chan struct{}, o.maxInflight),
		closeCh:  make(chan struct{}),
		idCache:  make(map[string]uint32),
	}
	c.reg.init()
	c.worker = newWorkerPool(o.handlerWorkers, o.handlerQueue)
	return c
}

// ID returns the client id assigned by ubusd to the current connection,
// or 0 when not connected.
func (c *Conn) ID() uint32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sess == nil || c.sess.isDead() {
		return 0
	}
	return c.sess.id
}

// Close closes the connection. Pending requests fail with ErrClosed and
// handler workers are stopped after the running handlers return.
func (c *Conn) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	close(c.closeCh)
	s := c.sess
	c.mu.Unlock()
	if s != nil {
		s.close(ErrClosed)
		<-s.readerDone
	}
	c.recon.wait()
	c.shutdown()
	return nil
}

func (c *Conn) shutdown() {
	c.worker.stop()
}

func (c *Conn) isClosed() bool {
	select {
	case <-c.closeCh:
		return true
	default:
		return false
	}
}

// dial opens a socket, reads HELLO and starts the reader.
func (c *Conn) dial(ctx context.Context) (*session, error) {
	nc, err := c.connect(ctx)
	if err != nil {
		return nil, err
	}
	s := newSession(c, nc)
	if err := s.handshake(ctx); err != nil {
		nc.Close()
		return nil, err
	}
	go s.readLoop()
	return s, nil
}

func (c *Conn) connect(ctx context.Context) (*net.UnixConn, error) {
	var d net.Dialer
	nc, err := d.DialContext(ctx, "unix", c.opts.socketPath)
	if err != nil && !c.opts.explicitPath && c.opts.socketPath == DefaultSocketPath && isNotExist(err) {
		nc, err = d.DialContext(ctx, "unix", LegacySocketPath)
	}
	if err != nil {
		return nil, fmt.Errorf("ubusio: connect: %w", err)
	}
	return nc.(*net.UnixConn), nil
}

func isNotExist(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOENT)
}

// session returns the live session, connecting first in lazy or
// reconnect mode.
func (c *Conn) session(ctx context.Context) (*session, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, ErrClosed
	}
	s := c.sess
	c.mu.Unlock()
	if s != nil && !s.isDead() {
		return s, nil
	}
	if !c.opts.lazy && c.opts.reconnect == nil {
		return nil, ErrConnectionLost
	}
	return c.recon.connectNow(ctx, c)
}

// withTimeout applies the default request timeout to contexts without a
// deadline.
func (c *Conn) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok || c.opts.requestTimeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, c.opts.requestTimeout)
}

func (c *Conn) acquire(ctx context.Context) error {
	select {
	case c.inflight <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-c.closeCh:
		return ErrClosed
	}
}

func (c *Conn) release() { <-c.inflight }

// peerMatch decides whether a reply from peer belongs to a request.
type peerMatch func(peer uint32) bool

func peerIs(id uint32) peerMatch { return func(p uint32) bool { return p == id } }

// roundTrip sends a request built by build and feeds every reply to
// handle until handle reports completion. build receives the sequence
// number to use.
func (c *Conn) roundTrip(ctx context.Context, typ uint8, peer uint32, match peerMatch,
	build func(m *msgBuilder) error, handle func(*session, *message) (bool, error)) error {
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	if err := c.acquire(ctx); err != nil {
		return err
	}
	defer c.release()

	s, err := c.session(ctx)
	if err != nil {
		return err
	}
	req, err := s.newRequest(match)
	if err != nil {
		return err
	}
	defer s.removeRequest(req)

	m := newMsg(typ, req.seq, peer)
	if err := build(m); err != nil {
		return err
	}
	frame, err := m.finish(c.opts.maxMessageSize)
	if err != nil {
		return err
	}
	if err := s.write(ctx, frame); err != nil {
		return err
	}
	for {
		msg, err := req.next(ctx, c.closeCh)
		if err != nil {
			return err
		}
		done, err := handle(s, msg)
		if done || err != nil {
			return err
		}
	}
}

// replyStatus extracts the status of a STATUS message.
func replyStatus(m *message) error {
	if !m.attrs.has[attrStatus] {
		return fmt.Errorf("%w: status message without status", ErrProtocol)
	}
	if m.attrs.status == 0 {
		return nil
	}
	return Status(m.attrs.status)
}

// session is one socket connection with its reader goroutine.
type session struct {
	c  *Conn
	nc *net.UnixConn
	id uint32

	wlock chan struct{}

	mu      sync.Mutex
	reqs    map[uint16]*request
	nextSeq uint16
	dead    bool
	err     error

	readerDone chan struct{}
}

func newSession(c *Conn, nc *net.UnixConn) *session {
	return &session{
		c:          c,
		nc:         nc,
		wlock:      make(chan struct{}, 1),
		reqs:       make(map[uint16]*request),
		readerDone: make(chan struct{}),
	}
}

func (s *session) handshake(ctx context.Context) error {
	if dl, ok := ctx.Deadline(); ok {
		s.nc.SetReadDeadline(dl)
	}
	stop := context.AfterFunc(ctx, func() { s.nc.SetReadDeadline(time.Unix(1, 0)) })
	defer stop()
	var hb [frameHeaderLen]byte
	h, _, err := readFrame(s.nc, hb[:], s.c.opts.maxMessageSize)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("ubusio: handshake: %w", err)
	}
	if h.typ != msgHello {
		return fmt.Errorf("%w: expected hello, got message type %d", ErrProtocol, h.typ)
	}
	if !stop() {
		// The cancellation callback ran; the context is done.
		return ctx.Err()
	}
	s.nc.SetReadDeadline(time.Time{})
	s.id = h.peer
	return nil
}

func (s *session) isDead() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dead
}

// close shuts the socket down and fails all pending requests with err.
func (s *session) close(err error) {
	s.mu.Lock()
	if s.dead {
		s.mu.Unlock()
		return
	}
	s.dead = true
	s.err = err
	reqs := s.reqs
	s.reqs = make(map[uint16]*request)
	s.mu.Unlock()
	s.nc.Close()
	for _, r := range reqs {
		r.fail(err)
	}
}

func (s *session) newRequest(match peerMatch) (*request, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dead {
		return nil, ErrConnectionLost
	}
	for i := 0; i <= 0xffff; i++ {
		s.nextSeq++
		if _, busy := s.reqs[s.nextSeq]; !busy {
			r := &request{seq: s.nextSeq, match: match, signal: make(chan struct{}, 1)}
			s.reqs[r.seq] = r
			return r, nil
		}
	}
	return nil, errors.New("ubusio: no free sequence number")
}

func (s *session) removeRequest(r *request) {
	s.mu.Lock()
	if s.reqs[r.seq] == r {
		delete(s.reqs, r.seq)
	}
	s.mu.Unlock()
}

// write sends one complete frame. A write interrupted after part of the
// frame went out desynchronises the stream, so the session is closed.
func (s *session) write(ctx context.Context, frame []byte) error {
	select {
	case s.wlock <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-s.wlock }()
	if s.isDead() {
		return ErrConnectionLost
	}
	dl, _ := ctx.Deadline()
	s.nc.SetWriteDeadline(dl)
	fired := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		s.nc.SetWriteDeadline(time.Unix(1, 0))
		close(fired)
	})
	n, err := s.nc.Write(frame)
	if !stop() {
		<-fired
	}
	if err == nil {
		return nil
	}
	if n > 0 {
		s.close(ErrConnectionLost)
		return ErrConnectionLost
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return context.DeadlineExceeded
	}
	s.close(ErrConnectionLost)
	return ErrConnectionLost
}

func (s *session) readLoop() {
	defer close(s.readerDone)
	var hb [frameHeaderLen]byte
	for {
		h, body, err := readFrame(s.nc, hb[:], s.c.opts.maxMessageSize)
		if err != nil {
			s.close(ErrConnectionLost)
			s.c.lost(s, err)
			return
		}
		attrs, perr := parseAttrs(body)
		m := &message{header: h, attrs: attrs}
		switch h.typ {
		case msgStatus, msgData:
			s.deliver(m, perr)
		case msgInvoke, msgNotify, msgUnsubscribe:
			if perr == nil {
				s.c.incoming(s, m)
			}
		}
	}
}

func (s *session) deliver(m *message, perr error) {
	s.mu.Lock()
	r := s.reqs[m.seq]
	s.mu.Unlock()
	if r == nil || !r.match(m.peer) {
		return
	}
	if perr != nil {
		r.fail(perr)
		return
	}
	r.push(m)
}

// request collects the replies to one outgoing message.
type request struct {
	seq    uint16
	match  peerMatch
	signal chan struct{}

	mu    sync.Mutex
	queue []*message
	err   error
}

func (r *request) push(m *message) {
	r.mu.Lock()
	r.queue = append(r.queue, m)
	r.mu.Unlock()
	select {
	case r.signal <- struct{}{}:
	default:
	}
}

func (r *request) fail(err error) {
	r.mu.Lock()
	if r.err == nil {
		r.err = err
	}
	r.mu.Unlock()
	select {
	case r.signal <- struct{}{}:
	default:
	}
}

// next returns the next reply, waiting for it if needed. Replies queued
// before a failure are still returned first.
func (r *request) next(ctx context.Context, closed <-chan struct{}) (*message, error) {
	for {
		r.mu.Lock()
		if len(r.queue) > 0 {
			m := r.queue[0]
			r.queue[0] = nil
			r.queue = r.queue[1:]
			r.mu.Unlock()
			return m, nil
		}
		err := r.err
		r.mu.Unlock()
		if err != nil {
			return nil, err
		}
		select {
		case <-r.signal:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-closed:
			return nil, ErrClosed
		}
	}
}

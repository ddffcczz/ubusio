package ubusio

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"sync"
	"sync/atomic"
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

	// mu guards the life and link state (see lifecycle.go), sess,
	// graceful and everConnected.
	mu       sync.Mutex
	life     lifeState
	link     linkState
	sess     *session
	graceful bool
	closeCh  chan struct{} // closed on entering Closed
	torn     chan struct{} // closed when teardown has finished

	cacheMu sync.Mutex
	idCache map[string]uint32

	reg    registry
	worker *workerPool
	recon  reconnector

	// closedCtx ends when the connection closes: it bounds the transport
	// and draining. handlerCtx, given to handlers, is derived from it.
	// reconnectCtx ends when Shutdown starts, or on Close: it bounds
	// dialing, restoring, repairing and resubscribing.
	closedCtx       context.Context
	closedCancel    context.CancelFunc
	handlerCtx      context.Context
	reconnectCtx    context.Context
	reconnectCancel context.CancelFunc

	writers sync.WaitGroup // outbox writers of all sessions
	bg      sync.WaitGroup // registration changes in progress (see spawn)

	watcherMu ctxMutex
	watcher   *Listener

	budget budget
	fds    fdTracker

	restoreMu     sync.Mutex
	restoreFailed []*restoreItem

	stats struct {
		budgetExceeded       atomic.Uint64
		droppedEvents        atomic.Uint64
		droppedNotifications atomic.Uint64
		droppedMonitor       atomic.Uint64
		fdsLost              atomic.Uint64
		droppedReplies       atomic.Uint64
		overloadedCalls      atomic.Uint64
	}

	// regSem is held shared by registration changes and exclusively
	// while registrations are restored on a new session. monOp
	// serialises adding and removing the monitor at ubusd.
	regSem        rwSem
	monOp         ctxMutex
	everConnected bool
}

// Dial connects to ubusd and waits for its greeting. The context bounds
// the connection attempt only.
func Dial(ctx context.Context, opts ...Option) (*Conn, error) {
	c := newConn(opts)
	if c.opts.lazy {
		return c, nil
	}
	err := c.recon.take(c)
	if err == nil {
		err = c.dialFor(ctx)
		if h := c.opts.hooks.dialed; h != nil {
			h(c)
		}
		c.recon.releaseDialed(c)
	}
	if err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

func newConn(opts []Option) *Conn {
	o := defaultOptions()
	for _, f := range opts {
		f(&o)
	}
	c := &Conn{
		opts:      o,
		decoder:   blobmsg.Decoder{MaxDepth: o.maxDepth, MaxSize: o.maxMessageSize},
		inflight:  make(chan struct{}, o.maxInflight),
		closeCh:   make(chan struct{}),
		torn:      make(chan struct{}),
		monOp:     newCtxMutex(),
		watcherMu: newCtxMutex(),
		idCache:   make(map[string]uint32),
	}
	c.reg.init()
	c.worker = newWorkerPool(o.handlerWorkers, o.handlerQueue)
	c.worker.afterTake = o.hooks.afterTake
	c.closedCtx, c.closedCancel = context.WithCancel(context.Background())
	c.handlerCtx = c.closedCtx
	c.reconnectCtx, c.reconnectCancel = context.WithCancel(c.closedCtx)
	limit := o.memoryBudget
	if min := o.maxMessageSize + readSlack; limit < min {
		limit = min
	}
	c.budget.limit = int64(limit)
	return c
}

// Stats are counters of messages this connection had to drop.
//
// ubusd itself drops messages silently when a client's output queue
// exceeds its limit (1 MiB by default) and the protocol has no sequence
// numbers to detect that, so these counters only cover local drops.
// Treat events and notifications as best-effort and resynchronise state
// by querying periodically.
type Stats struct {
	// DroppedEvents counts events not delivered because a listener's
	// queue was full.
	DroppedEvents uint64
	// DroppedNotifications counts notifications not delivered because a
	// subscriber's queue was full, or, for those that expect no reply,
	// because their session ended before they were handled.
	DroppedNotifications uint64
	// DroppedMonitorMessages counts monitor messages not delivered
	// because the monitor's queue was full.
	DroppedMonitorMessages uint64
	// FDsLost counts messages that came with ancillary data that could
	// not be received (truncated or malformed): a file descriptor may have
	// been sent with them that was lost. See ErrFDLost.
	FDsLost uint64
	// OverloadedCalls counts incoming method calls answered with the
	// overload status because the handler queue was full.
	OverloadedCalls uint64
	// BudgetExceeded counts messages refused because the memory budget
	// was exhausted (see WithMemoryBudget); they are also counted in the
	// fields above where applicable.
	BudgetExceeded uint64
	// DroppedReplies counts status replies that the library itself owed
	// to a caller (request refused because the object, the connection or
	// the session it arrived on is going away, unknown method, invalid
	// arguments, overload) and did not write: the reply queue of the
	// session (256 replies) was full, the session or the connection ended
	// first, or the write failed. It also counts a failure to send the
	// status when a handler returns. Each lost reply counts once. Errors
	// of Reply and Complete calls are returned to their caller and not
	// counted. OverloadedCalls counts
	// calls refused for overload whether or not that reply got out, so a
	// lost overload reply appears in both.
	DroppedReplies uint64
	// BufferedBytes is the message data currently buffered.
	BufferedBytes int64
}

// budget is a connection-wide limit on buffered message data.
type budget struct {
	limit int64
	used  atomic.Int64
}

// msgOverhead is charged to the budget for every buffered message on top
// of its data, so that floods of tiny messages are bounded as well.
const msgOverhead = 256

func cost(dataLen int) int { return dataLen + msgOverhead }

// take reserves n bytes, reporting false if that exceeds the limit.
func (b *budget) take(n int) bool {
	if b.used.Add(int64(n)) > b.limit {
		b.used.Add(-int64(n))
		return false
	}
	return true
}

func (b *budget) give(n int) { b.used.Add(-int64(n)) }

// ErrMemoryBudget is returned when the connection's memory budget for
// buffered data is exhausted (see WithMemoryBudget).
var ErrMemoryBudget = errors.New("ubusio: connection memory budget exhausted")

// reserve takes n bytes from the budget, counting refusals.
func (c *Conn) reserve(n int) bool {
	if c.budget.take(n) {
		return true
	}
	c.stats.budgetExceeded.Add(1)
	return false
}

// Stats returns the connection's drop counters.
func (c *Conn) Stats() Stats {
	return Stats{
		DroppedEvents:          c.stats.droppedEvents.Load(),
		DroppedNotifications:   c.stats.droppedNotifications.Load(),
		DroppedMonitorMessages: c.stats.droppedMonitor.Load(),
		DroppedReplies:         c.stats.droppedReplies.Load(),
		FDsLost:                c.stats.fdsLost.Load(),
		OverloadedCalls:        c.stats.overloadedCalls.Load(),
		BudgetExceeded:         c.stats.budgetExceeded.Load(),
		BufferedBytes:          c.budget.used.Load(),
	}
}

// ID returns the client id assigned by ubusd to the current connection,
// or 0 when not connected.
func (c *Conn) ID() uint32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.life == lifeClosed || c.link != linkUp || c.sess.isDead() {
		return 0
	}
	return c.sess.id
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
	c.writers.Add(1)
	go s.writeLoop()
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
	return c.sessionUntil(ctx, time.Time{})
}

func (c *Conn) sessionUntil(ctx context.Context, until time.Time) (*session, error) {
	c.mu.Lock()
	life, link, s := c.life, c.link, c.sess
	c.mu.Unlock()
	switch {
	case life == lifeClosed:
		return nil, ErrClosed
	case link == linkUp && !s.isDead():
		return s, nil
	case life == lifeDraining:
		return nil, ErrShuttingDown
	case !c.opts.lazy && c.opts.reconnect == nil:
		return nil, ErrConnectionLost
	}
	ctx, cancel := bounded(ctx, until)
	defer cancel()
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

func (c *Conn) acquire(ctx context.Context, until time.Time) error {
	if err := expired(ctx, until); err != nil {
		return err
	}
	if c.isClosed() {
		return ErrClosed
	}
	select {
	case c.inflight <- struct{}{}:
		return nil
	default:
	}
	ctx, cancel := bounded(ctx, until)
	defer cancel()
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

// exchange describes one outgoing message and how its replies are
// handled.
type exchange struct {
	typ   uint8
	peer  uint32
	match peerMatch
	build func(m *msgBuilder) error
	// onReader, if set, sees every matching reply on the reader
	// goroutine before it is queued, also those that arrive after the
	// request was given up. It must not block.
	onReader func(*session, *message)
	// handle processes replies in the caller's goroutine until it
	// reports completion. A nil handle means no reply is expected.
	handle func(*session, *message) (bool, error)
	// single is set when handle takes at most one data reply and has
	// nothing to do with it before the status.
	single bool
	// until is the end of the default request timeout of the operation
	// this exchange is part of; zero means that of the exchange itself,
	// if its context has no deadline.
	until time.Time
	// sess pins the exchange to a session (used while restoring state
	// after a reconnect); nil means the current session.
	sess *session
	// fd is sent with the message (SCM_RIGHTS).
	fd *os.File
	// wantFD is set when the caller wants a descriptor that comes with
	// the final status; descriptors of other requests are closed on
	// arrival.
	wantFD bool
}

// roundTrip runs a standard exchange on the current session.
func (c *Conn) roundTrip(ctx context.Context, typ uint8, peer uint32, match peerMatch,
	build func(m *msgBuilder) error, handle func(*session, *message) (bool, error)) error {
	return c.do(ctx, exchange{typ: typ, peer: peer, match: match, build: build, handle: handle})
}

func (c *Conn) do(ctx context.Context, x exchange) error {
	until := x.until
	if until.IsZero() {
		until = c.defaultUntil(ctx)
	}
	// In-flight requests are outstanding work for Shutdown.
	c.worker.work.add()
	defer c.worker.work.done()
	// Get the session before taking an inflight slot: requests waiting
	// for a reconnect must not starve the restore that ends the wait.
	s := x.sess
	if s == nil {
		var err error
		if s, err = c.sessionUntil(ctx, until); err != nil {
			return err
		}
	}
	if err := c.acquire(ctx, until); err != nil {
		return err
	}
	defer c.release()
	var seq uint16
	var req *request
	clean := false
	if x.handle != nil {
		var err error
		if req, err = s.newRequest(x.match, x.onReader, until); err != nil {
			return err
		}
		defer func() { s.removeRequest(req, clean) }()
		req.wantFD.Store(x.wantFD)
		req.single.Store(x.single)
		seq = req.seq
	} else {
		seq = s.allocSeq()
	}

	m := newMsg(x.typ, seq, x.peer)
	if err := x.build(m); err != nil {
		return err
	}
	frame, err := m.finish(c.opts.maxMessageSize)
	if err != nil {
		return err
	}
	if err := s.write(ctx, until, frame, x.fd); err != nil {
		return err
	}
	if req == nil {
		return nil
	}
	for {
		msg, err := req.next(ctx, c.closeCh)
		if err != nil {
			return err
		}
		done, err := x.handle(s, msg)
		if msg.fd != nil {
			c.dropFD(msg) // the handler did not take it
		}
		if done || err != nil {
			// Unless the final status arrived, more replies may still
			// come for this sequence number.
			clean = done && msg.typ == msgStatus
			return err
		}
	}
}

// sendFrame writes a reply-less frame on a session (replies to incoming
// requests).
func (s *session) sendFrame(ctx context.Context, m *msgBuilder, fd *os.File) error {
	frame, err := m.finish(s.c.opts.maxMessageSize)
	if err != nil {
		return err
	}
	return s.write(ctx, time.Time{}, frame, fd)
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
	try   tryWriter // guarded by wlock

	mu      sync.Mutex
	reqs    map[uint16]*request
	nextSeq uint16
	// stale holds sequence numbers of requests abandoned before their
	// final status, with the time they may be reused: a late reply must
	// not reach a new request.
	stale map[uint16]staleSeq
	dead  bool
	err   error
	// timer ends requests at their default timeout; timerAt is when it
	// fires next, zero if it is not armed (see deadline.go).
	timer   *time.Timer
	timerAt time.Time

	readerDone chan struct{}
	deadCh     chan struct{} // closed when the session is closed
	out        outbox

	// bigMonitor is set while ubusd may send monitor reports on this
	// session (from before "add" until "remove" was answered): they may
	// exceed a lowered message limit.
	bigMonitor atomic.Bool
}

func newSession(c *Conn, nc *net.UnixConn) *session {
	s := &session{
		c:          c,
		nc:         nc,
		wlock:      make(chan struct{}, 1),
		reqs:       make(map[uint16]*request),
		stale:      make(map[uint16]staleSeq),
		readerDone: make(chan struct{}),
		deadCh:     make(chan struct{}),
		out:        outbox{wake: make(chan struct{}, 1)},
	}
	s.try.init(nc)
	return s
}

func (s *session) handshake(ctx context.Context) error {
	// Not the context's deadline: the socket could reach it before the
	// context does, and the error would not be the context's.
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
	close(s.deadCh)
	if s.timer != nil {
		s.timer.Stop()
	}
	s.mu.Unlock()
	s.nc.Close()
	for _, r := range reqs {
		r.fail(err)
	}
}

// lostErr is what an operation that found the session ended reports:
// ErrClosed after Conn.Close, else ErrConnectionLost.
func (s *session) lostErr() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lostErrLocked()
}

func (s *session) lostErrLocked() error {
	if s.err == ErrClosed {
		return ErrClosed
	}
	return ErrConnectionLost
}

func (s *session) newRequest(match peerMatch, onReader func(*session, *message), until time.Time) (*request, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dead {
		return nil, s.lostErrLocked()
	}
	for i := 0; i <= 0xffff; i++ {
		s.nextSeq++
		if !s.busy(s.nextSeq) {
			r := &request{seq: s.nextSeq, match: match, onReader: onReader, signal: make(chan struct{}, 1), until: until, c: s.c}
			s.reqs[r.seq] = r
			s.watchLocked(until)
			return r, nil
		}
	}
	return nil, errors.New("ubusio: no free sequence number")
}

// allocSeq returns a sequence number for a message that expects no
// reply, avoiding numbers of pending requests.
func (s *session) allocSeq() uint16 {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := 0; i <= 0xffff; i++ {
		s.nextSeq++
		if !s.busy(s.nextSeq) {
			break
		}
	}
	return s.nextSeq
}

// busy reports whether seq is taken by a pending or recently abandoned
// request; s.mu must be held.
func (s *session) busy(seq uint16) bool {
	if _, ok := s.reqs[seq]; ok {
		return true
	}
	if st, ok := s.stale[seq]; ok {
		if time.Now().Before(st.until) {
			return true
		}
		delete(s.stale, seq)
	}
	return false
}

func (s *session) removeRequest(r *request, clean bool) {
	r.release()
	s.mu.Lock()
	if s.reqs[r.seq] == r {
		delete(s.reqs, r.seq)
		if !clean {
			s.stale[r.seq] = staleSeq{until: time.Now().Add(staleSeqTTL), match: r.match, onReader: r.onReader}
		}
	}
	s.mu.Unlock()
}

// staleSeq keeps the sequence number of an abandoned request out of use.
type staleSeq struct {
	until time.Time
	// For late replies, of requests that watch theirs.
	match    peerMatch
	onReader func(*session, *message)
}

// staleSeqTTL is how long the sequence number of an abandoned request is
// kept out of use.
const staleSeqTTL = 2 * time.Minute

// write sends one complete frame. A write interrupted after part of the
// frame went out desynchronises the stream, so the session is closed.
// until is the end of the default request timeout, if one applies.
//
// The socket almost always takes a frame at once, so that is tried first;
// deadlines and cancellation are set up only for a write that has to
// wait.
func (s *session) write(ctx context.Context, until time.Time, frame []byte, fd *os.File) error {
	select {
	case s.wlock <- struct{}{}:
	default:
		if err := s.lockWrite(ctx, until); err != nil {
			return err
		}
	}
	defer func() { <-s.wlock }()
	if s.isDead() {
		return s.lostErr()
	}
	if err := expired(ctx, until); err != nil {
		return err
	}
	var n int
	var err error
	if fd == nil {
		n, err = s.try.write(frame)
		if err == nil {
			if n == len(frame) {
				return nil
			}
			var m int
			m, err = s.writeWaiting(ctx, until, frame[n:], nil)
			n += m
		}
	} else {
		n, err = s.writeWaiting(ctx, until, frame, fd)
	}
	if err == nil {
		return nil
	}
	if n == 0 && (err == ErrInvalidFD || err == ErrFDUnsupported) {
		return err // nothing was written; the session is fine
	}
	if n > 0 {
		s.close(ErrConnectionLost)
		return s.lostErr()
	}
	if cerr := expired(ctx, until); cerr != nil {
		return cerr
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		if cdl, ok := ctx.Deadline(); ok && !time.Now().Before(cdl) {
			return context.DeadlineExceeded
		}
		return ErrWriteTimeout
	}
	s.close(ErrConnectionLost)
	return s.lostErr()
}

// lockWrite waits for the write lock.
func (s *session) lockWrite(ctx context.Context, until time.Time) error {
	ctx, cancel := bounded(ctx, until)
	defer cancel()
	select {
	case s.wlock <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-s.deadCh:
		return s.lostErr()
	}
}

// writeWaiting writes frame, waiting as long as ctx, until and the write
// timeout allow, so that a stuck ubusd cannot block a goroutine. It
// leaves no write deadline behind; the write lock must be held.
func (s *session) writeWaiting(ctx context.Context, until time.Time, frame []byte, fd *os.File) (int, error) {
	dl, _ := ctx.Deadline()
	if !until.IsZero() && (dl.IsZero() || until.Before(dl)) {
		dl = until
	}
	if wt := s.c.opts.writeTimeout; wt > 0 {
		if limit := time.Now().Add(wt); dl.IsZero() || limit.Before(dl) {
			dl = limit
		}
	}
	s.nc.SetWriteDeadline(dl)
	defer s.nc.SetWriteDeadline(time.Time{})
	fired := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		s.nc.SetWriteDeadline(time.Unix(1, 0))
		close(fired)
	})
	defer func() {
		if !stop() {
			<-fired
		}
	}()
	if fd == nil {
		return s.nc.Write(frame)
	}
	return writeWithFD(s.nc, frame, fd)
}

func (s *session) readLoop() {
	defer close(s.readerDone)
	src := newFrameSource(s.nc)
	defer src.close()
	// Callers are woken once for all the replies one receive brought:
	// before the reader waits for the socket again.
	var woken []*request
	for {
		if !src.ready() {
			for i, r := range woken {
				r.wake()
				woken[i] = nil
			}
			woken = woken[:0]
		}
		select {
		case <-s.deadCh:
			// Nothing buffered survives the session. A closed source
			// fails: what follows on the socket is not aligned with a
			// message any more.
			src.close()
		default:
		}
		h, body, fd, fdLost, err := src.next(s.c.opts.maxMessageSize, &s.bigMonitor)
		if err != nil {
			for _, r := range woken {
				r.wake()
			}
			s.close(ErrConnectionLost)
			// Nothing more is queued for this session: release what
			// waits for a worker, before a successor exists.
			s.c.worker.prune(s)
			s.c.lost(s, err)
			return
		}
		if fdLost {
			s.c.stats.fdsLost.Add(1)
		}
		if fd != nil {
			// Only requests and final statuses carry descriptors in
			// ubus (libubus ignores the others).
			if h.typ == msgStatus || h.typ == msgInvoke {
				s.c.fds.track(fd)
			} else {
				fd.Close()
				fd = nil
			}
		}
		if h.typ == msgMonitor {
			// Monitor messages use their own attribute numbering.
			s.c.monitorMessage(s, h, body)
			continue
		}
		attrs, perr := parseAttrs(body)
		m := &message{header: h, attrs: attrs, size: len(body), fd: fd, fdLost: fdLost}
		switch h.typ {
		case msgStatus, msgData:
			if r := s.deliver(m, perr); r != nil && (len(woken) == 0 || woken[len(woken)-1] != r) {
				woken = append(woken, r)
			}
		case msgInvoke, msgNotify, msgUnsubscribe:
			if perr == nil {
				s.c.incoming(s, m)
			}
		}
		if h.typ != msgStatus && m.fd != nil {
			s.c.dropFD(m) // not taken by anybody
		}
	}
}

// deliver queues a reply for its request. It returns the request if its
// caller has to be woken.
func (s *session) deliver(m *message, perr error) *request {
	s.mu.Lock()
	r := s.reqs[m.seq]
	if r == nil {
		if st := s.stale[m.seq]; st.onReader != nil && perr == nil && st.match(m.peer) {
			s.mu.Unlock()
			s.c.dropFD(m) // nobody will take it
			st.onReader(s, m)
			return nil
		}
	}
	s.mu.Unlock()
	if r == nil || !r.match(m.peer) {
		s.c.dropFD(m)
		return nil
	}
	if perr != nil {
		s.c.dropFD(m)
		r.fail(perr)
		return nil
	}
	if m.fd != nil && !r.wantFD.Load() {
		// Like libubus, close descriptors nobody asked for at once:
		// a hostile object owner must not be able to make us hold them.
		s.c.dropFD(m)
	}
	if r.onReader != nil {
		r.onReader(s, m)
	}
	if r.push(m) {
		return r
	}
	return nil
}

// request collects the replies to one outgoing message.
type request struct {
	wantFD   atomic.Bool
	fdKept   bool // guarded by mu
	seq      uint16
	match    peerMatch
	onReader func(*session, *message)
	signal   chan struct{}
	until    time.Time // end of the default request timeout, or zero
	// single is set before the request is sent when its caller takes at
	// most one data reply: the first one is then not worth waking it for.
	single atomic.Bool

	mu    sync.Mutex // only the descriptor tracker is locked under it
	queue []*message
	datas int // data replies queued so far, taken ones included
	bytes int
	err   error
	c     *Conn
}

// release returns the budget of replies nobody will consume.
func (r *request) release() {
	r.mu.Lock()
	r.c.budget.give(r.bytes)
	r.bytes = 0
	for _, m := range r.queue {
		r.c.dropFD(m)
	}
	r.queue = nil
	if r.err == nil {
		r.err = ErrClosed // late pushes are dropped
	}
	r.mu.Unlock()
}

// ErrTooManyReplies is returned by CallMany, CallIDMany, NotifyWait,
// Objects and wildcard Lookup
// when the replies exceed WithReplyLimits.
var ErrTooManyReplies = errors.New("ubusio: too many replies")

// push queues a reply and reports whether the caller has to be woken.
func (r *request) push(m *message) (wake bool) {
	r.mu.Lock()
	typ := m.typ
	switch {
	case r.err != nil:
		r.c.dropFD(m)
	case !r.c.reserve(cost(m.size)):
		r.err = ErrMemoryBudget
		r.c.dropFD(m)
	default:
		if m.fd != nil {
			// One descriptor per request: only the final status has one.
			if r.fdKept {
				r.c.dropFD(m)
			} else {
				r.fdKept = true
			}
		}
		r.queue = append(r.queue, m)
		r.bytes += cost(m.size)
		if typ == msgData {
			r.datas++
		}
	}
	// A single data reply can wait for the status that follows it; a
	// second one fails the call at once, whether or not the caller has
	// taken the first.
	wake = r.err != nil || typ != msgData || !r.single.Load() || r.datas > 1
	r.mu.Unlock()
	return wake
}

// wake lets next look at the request again.
func (r *request) wake() {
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
	r.wake()
}

// next returns the next reply, waiting for it if needed. Replies queued
// before a connection failure are still returned first; a done context or
// a closed connection ends the request at once.
func (r *request) next(ctx context.Context, closed <-chan struct{}) (*message, error) {
	for {
		// Cancellation and Close take effect even while replies are
		// buffered.
		if err := expired(ctx, r.until); err != nil {
			return nil, err
		}
		select {
		case <-closed:
			return nil, ErrClosed
		default:
		}
		r.mu.Lock()
		if len(r.queue) > 0 {
			m := r.queue[0]
			r.queue[0] = nil
			r.queue = r.queue[1:]
			r.bytes -= cost(m.size)
			r.c.budget.give(cost(m.size))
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

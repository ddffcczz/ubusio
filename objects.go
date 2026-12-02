package ubusio

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/ddffcczz/ubusio/blobmsg"
)

// Handler handles an incoming method call or subscription notification.
// It may send any number of data replies with req.Reply. Its return
// value becomes the reply status: nil is success, a Status is sent as is
// and any other error is reported as StatusUnknownError. To answer
// later, call req.Defer and finish with req.Complete.
//
// Handlers run on the connection's worker pool; ctx is cancelled when
// the connection is closed.
type Handler func(ctx context.Context, req *Request) error

// Method describes an exported method. Args is published as the method
// signature (as shown by "ubus -v list"); ubus does not enforce it.
type Method struct {
	Name    string
	Args    []ArgSignature
	Handler Handler
}

// Request is an incoming method call or notification.
type Request struct {
	// Method is the method name (for notifications: the notification
	// type chosen by the notifying object).
	Method string
	// Args is the call data.
	Args blobmsg.Table
	// User and Group identify the caller when ubusd provides them.
	User, Group string
	// CallerID is the ubus client id of the caller.
	CallerID uint32
	// NoReply is set for notifications sent without waiting for
	// replies; Reply and Complete are no-ops then.
	NoReply bool

	sess  *session
	seq   uint16
	objID uint32

	mu       sync.Mutex
	deferred bool
	counted  bool // a deferred request counted in the work tracker
	done     bool
	fd       *os.File // descriptor sent by the caller (see TakeFD)
	replyFD  *os.File // duplicate to send with the final status
}

// ErrAlreadyCompleted is returned by Reply and Complete after the
// request's final status was sent.
var ErrAlreadyCompleted = errors.New("ubusio: request already completed")

// Reply sends a data reply. It can be called several times before the
// request completes.
func (r *Request) Reply(data any) error {
	if r.NoReply {
		return nil
	}
	// Hold the lock while sending so that a concurrent Complete cannot
	// put the final status on the wire before this data.
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.done {
		return ErrAlreadyCompleted
	}
	m := newMsg(msgData, r.seq, r.CallerID)
	m.u32(attrObjID, r.objID)
	if err := m.nested(attrData, func(b []byte) ([]byte, error) { return blobmsg.AppendTable(b, data) }); err != nil {
		return err
	}
	return r.send(m, nil)
}

// Defer marks the request as answered later: the handler's return value
// is ignored and the request stays open until Complete.
func (r *Request) Defer() {
	r.mu.Lock()
	if !r.deferred && !r.done && !r.NoReply {
		// An open deferred request is outstanding work for Shutdown.
		r.sess.c.worker.work.add()
		r.counted = true
	}
	r.deferred = true
	r.mu.Unlock()
}

// Complete sends the final status of the request (see Handler for the
// mapping of err).
func (r *Request) Complete(err error) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.done {
		return ErrAlreadyCompleted
	}
	r.done = true
	if r.counted {
		r.counted = false
		defer r.sess.c.worker.work.done()
	}
	fd := r.replyFD
	r.replyFD = nil
	if fd != nil {
		defer r.sess.c.fds.drop(fd)
	}
	if r.NoReply {
		return nil
	}
	return r.sendStatus(statusOf(err), fd)
}

func (r *Request) sendStatus(st Status, fd *os.File) error {
	m := newMsg(msgStatus, r.seq, r.CallerID)
	m.u32(attrObjID, r.objID)
	m.u32(attrStatus, uint32(st))
	return r.send(m, fd)
}

func (r *Request) send(m *msgBuilder, fd *os.File) error {
	c := r.sess.c
	ctx, cancel := c.withTimeout(context.Background())
	defer cancel()
	if err := r.sess.sendFrame(ctx, m, fd); err != nil {
		if errors.Is(err, ErrMessageTooLarge) {
			return err
		}
		return fmt.Errorf("ubusio: reply: %w", err)
	}
	return nil
}

func statusOf(err error) Status {
	if err == nil {
		return StatusOK
	}
	var st Status
	if errors.As(err, &st) {
		return st
	}
	return StatusUnknownError
}

// Object is an object published on the bus.
type Object struct {
	c       *Conn
	path    string
	methods map[string]*Method
	sig     []byte
	onSubs  func(active bool)
	queue   *orderedQueue

	bind    bound
	active  atomic.Bool
	removed atomic.Bool

	// pending holds the calls accepted but not started yet, so that
	// Remove can discard them. A call starts only by taking itself out
	// under pmu.
	pmu     sync.Mutex
	pending map[*queuedCall]struct{}
}

// queuedCall is a method call waiting for a worker.
type queuedCall struct {
	req  *Request
	size int
}

// accept registers a call as pending; false once the object is removed.
func (o *Object) accept(q *queuedCall) bool {
	o.pmu.Lock()
	defer o.pmu.Unlock()
	if o.removed.Load() {
		return false
	}
	if o.pending == nil {
		o.pending = make(map[*queuedCall]struct{})
	}
	o.pending[q] = struct{}{}
	return true
}

// take removes q from the pending calls; false if Remove discarded it.
func (o *Object) take(q *queuedCall) bool {
	o.pmu.Lock()
	defer o.pmu.Unlock()
	_, ok := o.pending[q]
	delete(o.pending, q)
	return ok
}

// discardPending refuses every call that has not started. The replies are
// queued on their sessions' outboxes.
func (o *Object) discardPending() {
	o.pmu.Lock()
	pending := o.pending
	o.pending = nil
	o.pmu.Unlock()
	for q := range pending {
		o.c.budget.give(q.size)
		q.req.closeCallerFD()
		q.req.refuse(StatusNotFound)
	}
}

// ObjectOption configures an Object.
type ObjectOption func(*Object)

// OnSubscribers sets a callback invoked whenever the object gains its
// first subscriber (true) or loses its last one (false). Calls are
// delivered in order.
func OnSubscribers(fn func(active bool)) ObjectOption {
	return func(o *Object) { o.onSubs = fn }
}

// ID returns the object id assigned by ubusd. It changes after a
// reconnect.
func (o *Object) ID() uint32 { return o.bind.ID() }

// binding is the object id an entity has on one session.
type binding struct {
	s  *session
	id uint32
}

// bound holds the current binding of an object, listener or subscriber.
// Reading id and session together prevents using an id from an earlier
// session on a new one.
type bound struct{ p atomic.Pointer[binding] }

func (b *bound) set(s *session, id uint32) { b.p.Store(&binding{s: s, id: id}) }
func (b *bound) clear()                    { b.p.Store(nil) }

// ID returns the current id, 0 if not registered.
func (b *bound) ID() uint32 {
	if v := b.p.Load(); v != nil && !v.s.isDead() {
		return v.id
	}
	return 0
}

// idOn returns the id on session s, if the entity is registered there.
func (b *bound) idOn(s *session) (uint32, bool) {
	if v := b.p.Load(); v != nil && v.s == s {
		return v.id, true
	}
	return 0, false
}

// ErrNotRegistered is returned for operations on an object, listener or
// subscriber that is not (yet) registered on the current connection, for
// example because restoring it after a reconnect failed and is being
// retried (see Conn.RestoreStatus).
var ErrNotRegistered = errors.New("ubusio: not registered on the current connection")

// pinned waits for a live session and returns it with the entity's id on
// that session. Holding the registration lock while reading guarantees
// that a restore has either completed or not started.
func (c *Conn) pinned(ctx context.Context, b *bound) (*session, uint32, error) {
	for {
		s, err := c.session(ctx)
		if err != nil {
			return nil, 0, err
		}
		if err := c.regSem.RLock(ctx); err != nil {
			return nil, 0, err
		}
		id, ok := b.idOn(s)
		cur, _ := c.liveSession()
		c.regSem.RUnlock()
		if ok {
			return s, id, nil
		}
		if cur == s {
			return nil, 0, ErrNotRegistered
		}
		// The session changed meanwhile: try again.
	}
}

// removeBound removes the entity's object if it is registered on s.
func (c *Conn) removeBound(ctx context.Context, s *session, b *bound) error {
	id, ok := b.idOn(s)
	b.clear()
	if !ok {
		return nil
	}
	return c.removeObject(ctx, s, id)
}

// Path returns the object path.
func (o *Object) Path() string { return o.path }

// HasSubscribers reports whether the object currently has subscribers.
func (o *Object) HasSubscribers() bool { return o.active.Load() }

// AddObject publishes an object at path with the given methods.
//
// ctx bounds only the registration request, like the context of
// net.Dialer.DialContext: it does not govern the registration once it is
// established. The registration lasts until Close (or the connection is
// closed); use CloseOnDone to tie it to a context.
func (c *Conn) AddObject(ctx context.Context, path string, methods []Method, opts ...ObjectOption) (*Object, error) {
	if !validName(path) || strings.HasSuffix(path, "*") {
		return nil, opError("add object", path, "", ErrInvalidName)
	}
	o := &Object{c: c, path: path, methods: make(map[string]*Method, len(methods))}
	sig := make(blobmsg.Table, 0, len(methods))
	for i := range methods {
		m := &methods[i]
		if !validName(m.Name) || m.Handler == nil {
			return nil, opError("add object", path, m.Name, errors.New("invalid method"))
		}
		if _, dup := o.methods[m.Name]; dup {
			return nil, opError("add object", path, m.Name, errors.New("duplicate method"))
		}
		mm := *m
		o.methods[m.Name] = &mm
		args := make(blobmsg.Table, 0, len(m.Args))
		for _, a := range m.Args {
			if !validName(a.Name) {
				return nil, opError("add object", path, m.Name, errors.New("invalid argument name"))
			}
			args = append(args, blobmsg.Field{Name: a.Name, Value: int32(a.Type)})
		}
		sig = append(sig, blobmsg.Field{Name: m.Name, Value: args})
	}
	var err error
	if o.sig, err = blobmsg.Marshal(sig); err != nil {
		return nil, opError("add object", path, "", err)
	}
	for _, f := range opts {
		f(o)
	}
	o.queue = newOrderedQueue(c.worker, c.opts.handlerQueue)
	ok := false
	defer func() {
		if !ok {
			o.queue.close()
		}
	}()

	err = c.registration(ctx, func(s *session) error {
		id, err := c.addObject(ctx, s, path, o.sig, true, o)
		if err != nil {
			return err
		}
		o.bind.set(s, id)
		c.reg.mu.Lock()
		c.reg.objects[o] = struct{}{}
		c.reg.mu.Unlock()
		return nil
	})
	if err != nil {
		return nil, opError("add object", path, "", err)
	}
	ok = true
	return o, nil
}

// Close withdraws the object from the bus, like Remove with the default
// request timeout. It is idempotent.
func (o *Object) Close() error {
	return o.Remove(context.Background())
}

// CloseOnDone closes the object when ctx is done.
func (o *Object) CloseOnDone(ctx context.Context) {
	context.AfterFunc(ctx, func() { o.Close() })
}

// Remove withdraws the object from the bus. It is idempotent; a removed
// object is not restored after a reconnect. Remove does not wait for
// running handlers and may be called from one; calls not started yet are
// discarded and answered with StatusNotFound, and no handler of the
// object starts after Remove returns.
//
// Note for remote subscribers: after a reconnect the object is published
// again under a new id and ubusd has dropped existing subscriptions to
// it. Subscribers must subscribe again (this library does so
// automatically for path subscriptions, as does libubus auto-subscribe).
func (o *Object) Remove(ctx context.Context) error {
	if o.removed.Swap(true) {
		return nil
	}
	c := o.c
	o.queue.close()
	// Refuse the waiting calls first: ubusd drops replies of removed
	// objects, so they must be on the wire before the removal.
	o.discardPending()
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	err := c.removal(ctx, func() { delete(c.reg.objects, o) }, func(s *session) error {
		flushErr := s.flush(ctx)
		if err := c.removeBound(ctx, s, &o.bind); err != nil {
			return err
		}
		return flushErr
	})
	return opError("remove object", o.path, "", err)
}

// Notify sends a notification to all subscribers without waiting for
// replies.
func (o *Object) Notify(ctx context.Context, method string, data any) error {
	if !validName(method) {
		return opError("notify", o.path, method, ErrInvalidName)
	}
	payload, err := blobmsg.Marshal(data)
	if err != nil {
		return opError("notify", o.path, method, err)
	}
	done, err := o.c.admit(ctx)
	if err != nil {
		return opError("notify", o.path, method, err)
	}
	defer done()
	s, id, err := o.c.pinned(ctx, &o.bind)
	if err != nil {
		return opError("notify", o.path, method, err)
	}
	err = o.c.do(ctx, exchange{typ: msgNotify, peer: id, sess: s, build: func(m *msgBuilder) error {
		m.u32(attrObjID, id)
		m.str(attrMethod, method)
		if err := m.nested(attrData, func(b []byte) ([]byte, error) { return append(b, payload...), nil }); err != nil {
			return err
		}
		m.u8(attrNoReply, 1)
		return nil
	}})
	return opError("notify", o.path, method, err)
}

// NotifyResult is the answer of one subscriber to NotifyWait.
type NotifyResult struct {
	Subscriber uint32
	Status     Status
	Data       []blobmsg.Table
	// Done is false if the subscriber did not answer before the
	// context ended.
	Done bool
}

// NotifyWait sends a notification and waits until every subscriber has
// answered or ctx ends. The number of subscribers and the data replies
// collected are bounded by WithReplyLimits (ErrTooManyReplies). It
// returns one result per subscriber present when the notification was
// sent; on timeout the results collected so
// far are returned together with the context error.
func (o *Object) NotifyWait(ctx context.Context, method string, data any) ([]NotifyResult, error) {
	if !validName(method) {
		return nil, opError("notify", o.path, method, ErrInvalidName)
	}
	payload, err := blobmsg.Marshal(data)
	if err != nil {
		return nil, opError("notify", o.path, method, err)
	}
	done, err := o.c.admit(ctx)
	if err != nil {
		return nil, opError("notify", o.path, method, err)
	}
	defer done()
	s, id, err := o.c.pinned(ctx, &o.bind)
	if err != nil {
		return nil, opError("notify", o.path, method, err)
	}
	var (
		results []NotifyResult
		index   map[uint32]int
		pending int
		k       = o.c.newCollector()
	)
	err = o.c.do(ctx, exchange{
		typ:   msgNotify,
		peer:  id,
		sess:  s,
		match: func(uint32) bool { return true },
		build: func(m *msgBuilder) error {
			m.u32(attrObjID, id)
			m.str(attrMethod, method)
			return m.nested(attrData, func(b []byte) ([]byte, error) { return append(b, payload...), nil })
		},
		handle: func(_ *session, m *message) (bool, error) {
			if index == nil {
				// The first reply is the daemon's, listing subscribers.
				if m.peer != id || m.typ != msgStatus {
					return false, nil
				}
				if err := replyStatus(m); err != nil {
					return true, err
				}
				ids, err := u32List(m.attrs.subscribers)
				if err != nil {
					return true, err
				}
				if len(ids) > o.c.opts.maxReplies {
					return true, ErrTooManyReplies
				}
				index = make(map[uint32]int, len(ids))
				for _, sid := range ids {
					index[sid] = len(results)
					results = append(results, NotifyResult{Subscriber: sid})
				}
				pending = len(ids)
				return pending == 0, nil
			}
			i, ok := index[m.peer]
			if !ok || results[i].Done {
				return false, nil
			}
			if m.typ == msgData {
				if m.attrs.has[attrData] {
					t, err := o.c.decoder.DecodeTable(m.attrs.data)
					if err != nil {
						return true, err
					}
					if err := k.add(t, m.size); err != nil {
						return true, err
					}
					results[i].Data = append(results[i].Data, t)
				}
				return false, nil
			}
			results[i].Status = Status(m.attrs.status)
			results[i].Done = true
			pending--
			return pending == 0, nil
		},
	})
	return results, opError("notify", o.path, method, err)
}

// addObject registers an object on session s (nil: current session) and
// binds the returned id to recv before any message for it can be
// dispatched.
func (c *Conn) addObject(ctx context.Context, s *session, path string, sig []byte, withSig bool, recv any) (uint32, error) {
	var id uint32
	var got bool
	err := c.do(ctx, exchange{
		typ:   msgAddObject,
		match: peerIs(0),
		sess:  s,
		build: func(m *msgBuilder) error {
			if path != "" {
				m.str(attrObjPath, path)
			}
			if withSig {
				return m.nested(attrSignature, func(b []byte) ([]byte, error) { return append(b, sig...), nil })
			}
			return nil
		},
		onReader: func(s *session, m *message) {
			if m.typ == msgData && m.attrs.has[attrObjID] {
				c.reg.bind(s, m.attrs.objID, recv)
			}
		},
		handle: func(_ *session, m *message) (bool, error) {
			if m.typ == msgData {
				if m.attrs.has[attrObjID] {
					id, got = m.attrs.objID, true
				}
				return false, nil
			}
			return true, replyStatus(m)
		},
	})
	if err == nil && !got {
		err = fmt.Errorf("%w: no object id in reply", ErrProtocol)
	}
	if err != nil && got && s != nil {
		c.reg.unbind(s, id)
	}
	return id, err
}

// removeObject removes an object on session s. An object that is
// already gone counts as removed.
func (c *Conn) removeObject(ctx context.Context, s *session, id uint32) error {
	err := c.do(ctx, exchange{typ: msgRemoveObject, match: peerIs(0), sess: s, build: func(m *msgBuilder) error {
		m.u32(attrObjID, id)
		return nil
	}, handle: func(_ *session, m *message) (bool, error) {
		if m.typ == msgData {
			return false, nil
		}
		return true, replyStatus(m)
	}})
	c.reg.unbind(s, id)
	if errors.Is(err, StatusNotFound) {
		err = nil
	}
	return err
}

// registry tracks everything that must survive a reconnect and maps
// object ids of the current session to their receivers.
type registry struct {
	mu          sync.Mutex
	sess        *session
	byID        map[uint32]any
	objects     map[*Object]struct{}
	listeners   map[*Listener]struct{}
	subscribers map[*Subscriber]struct{}
	monitor     *Monitor
}

func (r *registry) init() {
	r.byID = make(map[uint32]any)
	r.objects = make(map[*Object]struct{})
	r.listeners = make(map[*Listener]struct{})
	r.subscribers = make(map[*Subscriber]struct{})
}

func (r *registry) bind(s *session, id uint32, recv any) {
	// A reply still being delivered by the reader of a dead session must
	// not reset the routing table of its successor.
	if s.isDead() {
		return
	}
	r.mu.Lock()
	if r.sess != s {
		r.sess = s
		r.byID = make(map[uint32]any)
	}
	r.byID[id] = recv
	r.mu.Unlock()
}

func (r *registry) unbind(s *session, id uint32) {
	r.mu.Lock()
	if r.sess == s {
		delete(r.byID, id)
	}
	r.mu.Unlock()
}

func (r *registry) lookup(s *session, id uint32) any {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sess != s {
		return nil
	}
	return r.byID[id]
}

// incoming dispatches requests sent to this client. It runs on the
// reader goroutine and must not block.
func (c *Conn) incoming(s *session, m *message) {
	a := &m.attrs
	switch m.typ {
	case msgInvoke:
		switch recv := c.reg.lookup(s, a.objID).(type) {
		case *Object:
			c.invokeObject(s, recv, m)
		case *Listener:
			recv.deliver(s, m)
		case *Subscriber:
			recv.deliver(s, m)
		default:
			c.reply(s, m, StatusNotFound)
		}
	case msgNotify:
		if o, ok := c.reg.lookup(s, a.objID).(*Object); ok && a.has[attrActive] {
			o.setActive(a.active)
		}
	case msgUnsubscribe:
		if sub, ok := c.reg.lookup(s, a.objID).(*Subscriber); ok && a.has[attrTarget] {
			sub.targetRemoved(a.target)
		}
	}
}

func (o *Object) setActive(active bool) {
	if o.active.Swap(active) == active || o.onSubs == nil {
		return
	}
	fn := o.onSubs
	o.queue.submit(func() {
		if !o.removed.Load() {
			fn(active)
		}
	}, nil)
}

func newIncoming(s *session, m *message) *Request {
	return &Request{
		Method:   m.attrs.method,
		User:     m.attrs.user,
		Group:    m.attrs.group,
		CallerID: m.peer,
		NoReply:  m.attrs.noReply,
		sess:     s,
		seq:      m.seq,
		objID:    m.attrs.objID,
	}
}

func (c *Conn) invokeObject(s *session, o *Object, m *message) {
	method := o.methods[m.attrs.method]
	if method == nil {
		c.reply(s, m, StatusMethodNotFound)
		return
	}
	req := newIncoming(s, m)
	req.fd = m.fd
	data := m.attrs.data
	size := cost(len(data))
	if !c.reserve(size) {
		c.stats.overloadedCalls.Add(1)
		c.reply(s, m, c.opts.overloadStatus)
		return
	}
	q := &queuedCall{req: req, size: size}
	if !o.accept(q) {
		c.budget.give(size)
		c.reply(s, m, StatusNotFound)
		return
	}
	run := func() {
		if !o.take(q) {
			return // discarded by Remove
		}
		defer c.budget.give(size)
		if h := c.opts.hooks.afterTake; h != nil {
			h()
		}
		if o.removed.Load() {
			req.closeCallerFD()
			req.refuse(StatusNotFound)
			return
		}
		c.runHandler(method.Handler, req, data)
	}
	drop := func() {
		if o.take(q) {
			c.budget.give(size)
			req.closeCallerFD()
		}
	}
	if res := c.worker.trySubmitWork(run, drop); res != submitted {
		if o.take(q) { // else Remove refused it already
			c.budget.give(size)
			if res == submitFull {
				c.stats.overloadedCalls.Add(1)
				c.reply(s, m, c.opts.overloadStatus)
			} else {
				c.reply(s, m, StatusNotFound) // shutting down
			}
		}
		return // m.fd is closed with the message
	}
	m.fd = nil // owned by the request now
}

// runHandler decodes the request data and runs h, then completes the
// request unless it was deferred.
func (c *Conn) runHandler(h Handler, req *Request, data []byte) {
	defer req.closeCallerFD()
	args, err := c.decoder.DecodeTable(data)
	if err != nil {
		req.Complete(StatusInvalidArgument)
		return
	}
	req.Args = args
	err = c.callHandler(h, req)
	req.mu.Lock()
	deferred := req.deferred
	req.mu.Unlock()
	if !deferred {
		req.Complete(err)
	}
}

func (c *Conn) callHandler(h Handler, req *Request) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("ubusio: handler panic: %v", p)
		}
	}()
	return h(c.handlerCtx, req)
}

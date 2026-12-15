package ubusio

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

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

	// running is set while the handler runs, open while a deferred request
	// awaits Complete: either makes the handler's context count for calls
	// made during Shutdown.
	running, open atomic.Bool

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
		r.open.Store(true)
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
		r.open.Store(false)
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
	if st, ok := errors.AsType[Status](err); ok {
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
	op      ctxMutex // see ops.go
	rm      remover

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

// start is the single point at which a pending call begins: it reports
// true if the handler is to run now. A call of a removed object is left
// to Remove. A call that arrived on a session that has ended since is not
// run, as it could never be answered.
func (o *Object) start(q *queuedCall) bool {
	o.pmu.Lock()
	_, ok := o.pending[q]
	if !ok || o.removed.Load() {
		o.pmu.Unlock()
		return false
	}
	delete(o.pending, q)
	o.pmu.Unlock()
	if o.c.halted() {
		o.c.budget.give(q.size)
		q.req.closeCallerFD()
		return false
	}
	if q.req.sess.isDead() {
		o.c.budget.give(q.size)
		q.req.closeCallerFD()
		q.req.refuse(StatusNotFound) // counted as dropped
		return false
	}
	return true
}

// take removes q from the pending calls; false if somebody else did.
func (o *Object) take(q *queuedCall) bool {
	o.pmu.Lock()
	defer o.pmu.Unlock()
	_, ok := o.pending[q]
	delete(o.pending, q)
	return ok
}

// discardPending refuses every call that has not started. The replies are
// queued on their sessions' outboxes when it returns, also if another
// goroutine is discarding at the same time.
func (o *Object) discardPending() (hadPending bool) {
	o.pmu.Lock()
	defer o.pmu.Unlock()
	hadPending = len(o.pending) > 0
	for q := range o.pending {
		o.c.budget.give(q.size)
		q.req.closeCallerFD()
		q.req.refuse(StatusNotFound)
	}
	o.pending = nil
	return hadPending
}

// ObjectOption configures an Object.
type ObjectOption func(*Object)

// OnSubscribers sets a callback invoked whenever the object gains its
// first subscriber (true) or loses its last one (false). Calls are
// delivered in order.
//
// Subscribers are those of the current connection to ubusd. When it is
// lost the object has none: the callback gets false, and true again once
// ubusd reports subscribers to the object restored after a reconnect.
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
// that a restore has either completed or not started. until is the end of
// the default request timeout of the operation, as in exchange.
func (c *Conn) pinned(ctx context.Context, b *bound, until time.Time) (*session, uint32, error) {
	for {
		s, err := c.sessionUntil(ctx, until)
		if err != nil {
			return nil, 0, err
		}
		if !c.regSem.tryRLock() {
			bctx, cancel := bounded(ctx, until)
			err := c.regSem.RLock(bctx)
			cancel()
			if err != nil {
				return nil, 0, err
			}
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
		if err := expired(ctx, until); err != nil {
			return nil, 0, err
		}
	}
}

// removeBound removes the entity's object if it is registered on s; the
// operation lock of the entity is held. The binding is kept if the object
// may still be there, so that the removal can be tried again.
func (c *Conn) removeBound(ctx context.Context, s *session, b *bound) error {
	id, ok := b.idOn(s)
	if !ok {
		return nil
	}
	err := c.removeObject(ctx, s, id)
	if !leftBehind(err) {
		b.clear()
	}
	return err
}

// removeAnywhere removes the entity's object from the live session it is
// registered on, which may still be being restored.
func (c *Conn) removeAnywhere(ctx context.Context, b *bound) error {
	v := b.p.Load()
	if v == nil || v.s.isDead() {
		return nil
	}
	return c.removeBound(ctx, v.s, b)
}

// Path returns the object path.
func (o *Object) Path() string { return o.path }

// HasSubscribers reports whether the object currently has subscribers.
// It is false while the object is not registered on a live connection
// (see OnSubscribers).
func (o *Object) HasSubscribers() bool { return o.active.Load() }

// endSubscribersOn ends the subscriber state of the objects registered on
// the ended session s. It runs on the reader of s after its last message,
// so no later report from s can set it again.
func (c *Conn) endSubscribersOn(s *session) {
	c.reg.mu.Lock()
	var ended []*Object
	for o := range c.reg.objects {
		if _, ok := o.bind.idOn(s); ok {
			ended = append(ended, o)
		}
	}
	c.reg.mu.Unlock()
	for _, o := range ended {
		o.setActive(false)
	}
}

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
	o := &Object{c: c, path: path, methods: make(map[string]*Method, len(methods)), op: newCtxMutex()}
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

	err = c.create(ctx, creation{
		op: o.op,
		run: func(ctx context.Context, s *session) error {
			id, err := c.addObject(ctx, s, path, o.sig, true, o)
			if err != nil {
				return err
			}
			o.bind.set(s, id)
			c.reg.mu.Lock()
			c.reg.objects[o] = struct{}{}
			c.reg.mu.Unlock()
			return nil
		},
		abandon: o.withdraw,
		undo: func(ctx context.Context, s *session) {
			o.withdraw()
			_ = o.unpublish(ctx)
		},
	})
	if err != nil {
		return nil, opError("add object", path, "", err)
	}
	ok = true
	return o, nil
}

// withdraw closes the object locally: no handler starts afterwards, calls
// not started are refused and it is not restored. It does not block.
func (o *Object) withdraw() {
	o.removed.Store(true)
	o.queue.close()
	// A queued call is pending until it is taken: without pending calls
	// the shared queue holds none of this object.
	if o.discardPending() {
		o.c.worker.pruneOwner(o)
	}
	o.c.reg.mu.Lock()
	delete(o.c.reg.objects, o)
	o.c.reg.mu.Unlock()
}

// unpublish removes a withdrawn object from ubusd; o.op held.
func (o *Object) unpublish(ctx context.Context) error {
	v := o.bind.p.Load()
	if v == nil || v.s.isDead() {
		return nil
	}
	// The refusals must be on the wire first: ubusd drops replies of
	// removed objects.
	flushErr := v.s.flush(ctx)
	if err := o.c.removeBound(ctx, v.s, &o.bind); err != nil {
		return err
	}
	return flushErr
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
// ctx bounds only the wait. The removal at ubusd goes on after it ends,
// and a further Remove waits for it and returns its result.
//
// Note for remote subscribers: after a reconnect the object is published
// again under a new id and ubusd has dropped existing subscriptions to
// it. Subscribers must subscribe again (this library does so
// automatically for path subscriptions, as does libubus auto-subscribe).
func (o *Object) Remove(ctx context.Context) error {
	o.withdraw()
	ctx, cancel := o.c.withTimeout(ctx)
	defer cancel()
	return opError("remove object", o.path, "", o.c.remove(ctx, &o.rm, o.op, o.unpublish))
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
	until := o.c.defaultUntil(ctx) // of the operation as a whole
	s, id, err := o.c.pinned(ctx, &o.bind, until)
	if err != nil {
		return opError("notify", o.path, method, err)
	}
	err = o.c.do(ctx, exchange{typ: msgNotify, peer: id, sess: s, until: until, build: func(m *msgBuilder) error {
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
// sent; on timeout the results collected so far are returned together with
// the context error. A subscriber that ubusd lists several times, having
// subscribed several times, is sent the notification as often: its result
// is Done when all are answered, holds the data of all and the first
// status other than StatusOK.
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
	until := o.c.defaultUntil(ctx) // of the operation as a whole
	s, id, err := o.c.pinned(ctx, &o.bind, until)
	if err != nil {
		return nil, opError("notify", o.path, method, err)
	}
	var (
		results []NotifyResult
		index   map[uint32]int
		// One variable, so that it costs no allocation more.
		owed struct {
			results int
			again   map[int]int // answers beyond one, by result
		}
		k = o.c.newCollector()
	)
	err = o.c.do(ctx, exchange{
		typ:   msgNotify,
		peer:  id,
		sess:  s,
		until: until,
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
				if len(index) < len(ids) {
					results, owed.again = mergeListed(ids, index)
				}
				owed.results = len(results)
				return owed.results == 0, nil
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
			if results[i].Status == StatusOK {
				results[i].Status = Status(m.attrs.status)
			}
			if owed.again[i] > 0 {
				owed.again[i]--
				return false, nil
			}
			results[i].Done = true
			owed.results--
			return owed.results == 0, nil
		},
	})
	return results, opError("notify", o.path, method, err)
}

// mergeListed makes one result of each subscriber in ids, some of which
// are listed more than once, and counts the further answers each owes. It
// rewrites index.
func mergeListed(ids []uint32, index map[uint32]int) ([]NotifyResult, map[int]int) {
	clear(index)
	results := make([]NotifyResult, 0, len(ids))
	again := make(map[int]int)
	for _, id := range ids {
		if i, ok := index[id]; ok {
			again[i]++
			continue
		}
		index[id] = len(results)
		results = append(results, NotifyResult{Subscriber: id})
	}
	return results, again
}

// addObject registers an object on session s (nil: current session) and
// binds the returned id to recv before any message for it can be
// dispatched.
func (c *Conn) addObject(ctx context.Context, s *session, path string, sig []byte, withSig bool, recv any) (uint32, error) {
	claim := newIDClaim(recv)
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
				c.objectIDArrived(s, claim, m.attrs.objID)
			}
		},
		handle: func(_ *session, m *message) (bool, error) {
			if m.typ != msgStatus {
				return false, nil
			}
			return true, replyStatus(m)
		},
	})
	if err == nil {
		if id, ok := claim.seen(); ok {
			return id, nil
		}
		err = fmt.Errorf("%w: no object id in reply", ErrProtocol)
	}
	if id, ok := claim.abandon(); ok && s != nil {
		if _, ok := errors.AsType[Status](err); ok {
			c.reg.unbind(s, id) // refused: there is no object to remove
		} else {
			c.discardObject(s, id) // read, but the final status never came
		}
	}
	return 0, err
}

// idClaim settles who deals with the object an add_object creates: the
// caller that waits for it or, once the caller gave up, the library. The
// caller and the reader goroutine, which may see the id at any time, also
// long after, meet only in this word, so that either order works and the
// object is removed once.
type idClaim struct {
	state atomic.Uint64 // 0, or one of the claim states with the id
	recv  atomic.Pointer[any]
}

const (
	claimSeen      uint64 = (iota + 1) << 32 // the id arrived
	claimAbandoned                           // given up, no id yet
	claimSettled                             // given up and the id dealt with
	claimMask      uint64 = 7 << 32
)

func newIDClaim(recv any) *idClaim {
	k := new(idClaim)
	k.recv.Store(&recv)
	return k
}

// objectIDArrived runs on the reader goroutine for each reply carrying an
// object id; only the first one counts.
func (c *Conn) objectIDArrived(s *session, k *idClaim, id uint32) {
	switch k.state.Load() {
	case 0:
		// Route to the receiver before anything else is read.
		if recv := k.recv.Load(); recv != nil {
			c.reg.bind(s, id, *recv)
		}
		if k.state.CompareAndSwap(0, claimSeen|uint64(id)) {
			return
		}
	case claimAbandoned:
	default:
		return
	}
	if k.state.CompareAndSwap(claimAbandoned, claimSettled) {
		c.reg.unbind(s, id)
		c.spawn(func() { c.discardObject(s, id) })
	}
}

// seen returns the id, if it arrived and the claim was not given up.
func (k *idClaim) seen() (uint32, bool) {
	v := k.state.Load()
	return uint32(v), v&claimMask == claimSeen
}

// abandon gives the claim up. It returns the id if it had arrived: the
// caller must deal with that object. Otherwise the reader will.
func (k *idClaim) abandon() (uint32, bool) {
	k.recv.Store(nil)
	for {
		v := k.state.Load()
		switch {
		case v == 0:
			if k.state.CompareAndSwap(0, claimAbandoned) {
				return 0, false
			}
		case v&claimMask == claimSeen:
			if k.state.CompareAndSwap(v, claimSettled) {
				return uint32(v), true
			}
		default:
			return 0, false
		}
	}
}

// discardObject removes an object left behind by a failed registration.
func (c *Conn) discardObject(s *session, id uint32) {
	ctx, cancel := c.cleanupContext(s)
	defer cancel()
	_ = c.removeObject(ctx, s, id)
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
		if !o.removed.Load() && !o.c.halted() {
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
		if h := c.opts.hooks.afterTake; h != nil {
			h()
		}
		started := false
		defer func() {
			if started {
				c.budget.give(size)
			}
		}()
		c.runHandler(method.Handler, req, data, func() bool {
			started = o.start(q)
			return started
		})
	}
	drop := func() {
		if o.take(q) {
			c.budget.give(size)
			req.closeCallerFD()
			if req.sess.isDead() && c.closedCtx.Err() == nil {
				req.refuse(StatusNotFound) // counted as dropped
			}
		}
	}
	if res := c.worker.trySubmitWork(s, o, run, drop); res != submitted {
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
	if o.removed.Load() {
		// Remove may have pruned the shared queue before this call was
		// queued: it set removed first, so one of the two sees the other.
		c.worker.pruneOwner(o)
	}
	if h := c.opts.hooks.accepted; h != nil {
		h()
	}
}

// runHandler decodes the request data and, if start allows it, runs h and
// completes the request unless it was deferred. start is the last check
// before the handler: after a false it has taken care of the request.
func (c *Conn) runHandler(h Handler, req *Request, data []byte, start func() bool) {
	defer req.closeCallerFD()
	args, err := c.decoder.DecodeTable(data)
	if !start() {
		return
	}
	if err != nil {
		req.refuse(StatusInvalidArgument)
		return
	}
	req.Args = args
	req.running.Store(true)
	err = c.callHandler(h, req)
	req.running.Store(false)
	req.mu.Lock()
	deferred := req.deferred
	req.mu.Unlock()
	if !deferred {
		if err := req.Complete(err); err != nil && !errors.Is(err, ErrAlreadyCompleted) {
			c.stats.droppedReplies.Add(1)
		}
	}
}

func (c *Conn) callHandler(h Handler, req *Request) (err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("ubusio: handler panic: %v", p)
		}
	}()
	return h(context.WithValue(c.handlerCtx, handlerKey{}, req), req)
}

package ubusio

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Subscriber receives notifications from the objects it subscribes to.
// Notifications are handled one at a time, in arrival order, by the
// subscriber's Handler; for notifications sent with NotifyWait the
// handler's result is returned to the notifying object.
//
// Subscriptions made by path are kept until Unsubscribe or Close: when
// the target object disappears the subscription becomes pending and is
// re-established as soon as an object with that path is published again,
// including after a reconnect.
type Subscriber struct {
	c        *Conn
	handler  Handler
	onRemove func(target uint32, path string)
	queue    *orderedQueue

	bind    bound
	closed  atomic.Bool
	dropped atomic.Uint64
	op      ctxMutex // see ops.go
	rm      remover

	mu     sync.Mutex
	byPath map[string]*subscription
	byID   map[uint32]*subscription
}

type subscription struct {
	path    string // empty for subscriptions made by id
	target  uint32 // 0 while pending
	running bool
	dirty   bool
}

// SubscriberOption configures a Subscriber.
type SubscriberOption func(*Subscriber)

// OnTargetRemoved sets a callback invoked when a subscribed object goes
// away (path is empty for subscriptions made by id). It runs in order
// with the notifications.
func OnTargetRemoved(fn func(target uint32, path string)) SubscriberOption {
	return func(s *Subscriber) { s.onRemove = fn }
}

// NewSubscriber creates a subscriber whose notifications are handled by h.
//
// ctx bounds only the registration request, like the context of
// net.Dialer.DialContext: it does not govern the registration once it is
// established. The registration lasts until Close (or the connection is
// closed); use CloseOnDone to tie it to a context.
func (c *Conn) NewSubscriber(ctx context.Context, h Handler, opts ...SubscriberOption) (*Subscriber, error) {
	if h == nil {
		return nil, opError("subscriber", "", "", errors.New("nil handler"))
	}
	s := &Subscriber{
		c:       c,
		handler: h,
		byPath:  make(map[string]*subscription),
		byID:    make(map[uint32]*subscription),
		op:      newCtxMutex(),
	}
	for _, f := range opts {
		f(s)
	}
	s.queue = newOrderedQueue(c.worker, c.opts.handlerQueue)
	err := c.create(ctx, creation{
		op: s.op,
		run: func(ctx context.Context, sess *session) error {
			if err := s.register(ctx, sess); err != nil {
				return err
			}
			c.reg.mu.Lock()
			c.reg.subscribers[s] = struct{}{}
			c.reg.mu.Unlock()
			return nil
		},
		abandon: s.withdraw,
		undo: func(ctx context.Context, _ *session) {
			s.withdraw()
			c.removeAnywhere(ctx, &s.bind)
		},
	})
	if err != nil {
		s.queue.close()
		return nil, opError("subscriber", "", "", err)
	}
	return s, nil
}

// withdraw closes the subscriber locally. It does not block.
func (s *Subscriber) withdraw() {
	s.closed.Store(true)
	s.queue.close()
	s.c.reg.mu.Lock()
	delete(s.c.reg.subscribers, s)
	s.c.reg.mu.Unlock()
}

// ID returns the subscriber's object id (it changes after a reconnect).
func (s *Subscriber) ID() uint32 { return s.bind.ID() }

// Dropped returns the number of notifications dropped because the
// handler could not keep up, or because their session ended before they
// were handled (those expecting no reply).
func (s *Subscriber) Dropped() uint64 { return s.dropped.Load() }

// Subscribe subscribes to the object at path, which must exist. ctx
// bounds only this request; the subscription lasts until Unsubscribe or
// Close.
func (s *Subscriber) Subscribe(ctx context.Context, path string) error {
	return s.subscribePath(ctx, path, false)
}

// Watch subscribes to the object at path as soon as it exists; it does
// not fail when the object is missing.
func (s *Subscriber) Watch(ctx context.Context, path string) error {
	return s.subscribePath(ctx, path, true)
}

func (s *Subscriber) subscribePath(ctx context.Context, path string, pending bool) error {
	if !validName(path) || strings.HasSuffix(path, "*") {
		return opError("subscribe", path, "", ErrInvalidName)
	}
	if s.closed.Load() {
		return opError("subscribe", path, "", ErrClosed)
	}
	defer s.c.holdDrain()() // Shutdown waits for a subscription under way
	// Watch for the target appearing before looking it up, so that no
	// registration can slip between the two.
	if err := s.c.ensureWatcher(ctx); err != nil {
		return opError("subscribe", path, "", err)
	}
	s.mu.Lock()
	if _, ok := s.byPath[path]; ok {
		s.mu.Unlock()
		return nil
	}
	sub := &subscription{path: path}
	s.byPath[path] = sub
	s.mu.Unlock()

	err := s.resync(ctx, sub)
	if err == nil {
		s.mu.Lock()
		missing := sub.target == 0
		s.mu.Unlock()
		if missing && !pending {
			err = StatusNotFound
		}
	}
	if err != nil && !(pending && errors.Is(err, StatusNotFound)) {
		s.mu.Lock()
		if s.byPath[path] == sub {
			delete(s.byPath, path)
		}
		target := sub.target
		if target != 0 {
			delete(s.byID, target)
		}
		s.mu.Unlock()
		if target != 0 {
			s.unsubscribeRaw(context.Background(), target)
		}
		return opError("subscribe", path, "", err)
	}
	return nil
}

// resync looks up and subscribes a pending path subscription. Concurrent
// attempts for the same subscription are folded into one, re-run if a
// trigger arrived meanwhile.
func (s *Subscriber) resync(ctx context.Context, sub *subscription) error {
	s.mu.Lock()
	if sub.running {
		sub.dirty = true
		s.mu.Unlock()
		return nil
	}
	sub.running = true
	s.mu.Unlock()
	for {
		err := s.trySubscribe(ctx, sub)
		s.mu.Lock()
		if sub.dirty && sub.target == 0 && s.byPath[sub.path] == sub {
			sub.dirty = false
			s.mu.Unlock()
			continue
		}
		sub.running = false
		sub.dirty = false
		s.mu.Unlock()
		return err
	}
}

func (s *Subscriber) trySubscribe(ctx context.Context, sub *subscription) error {
	return s.c.registration(ctx, func(sess *session) error { return s.trySubscribeOn(ctx, sess, sub) })
}

func (s *Subscriber) trySubscribeOn(ctx context.Context, sess *session, sub *subscription) error {
	s.mu.Lock()
	if sub.target != 0 || s.byPath[sub.path] != sub {
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()
	objs, err := s.c.lookup(ctx, time.Time{}, sess, sub.path, false)
	if errors.Is(err, StatusNotFound) || (err == nil && len(objs) == 0) {
		return nil // still pending
	}
	if err != nil {
		return err
	}
	target := objs[0].ID
	if err := s.watchMsg(ctx, sess, msgSubscribe, target); err != nil {
		if errors.Is(err, StatusNotFound) {
			return nil // vanished again: pending
		}
		return err
	}
	s.mu.Lock()
	if s.byPath[sub.path] != sub {
		// Unsubscribed meanwhile.
		s.mu.Unlock()
		s.watchMsg(ctx, sess, msgUnsubscribe, target)
		return nil
	}
	sub.target = target
	s.byID[target] = sub
	s.mu.Unlock()
	return nil
}

// SubscribeID subscribes to the object with the given id. Such
// subscriptions end when the target goes away or the connection is
// re-established.
func (s *Subscriber) SubscribeID(ctx context.Context, id uint32) error {
	if s.closed.Load() {
		return opError("subscribe", "", "", ErrClosed)
	}
	defer s.c.holdDrain()() // Shutdown waits for a subscription under way
	s.mu.Lock()
	if _, ok := s.byID[id]; ok {
		s.mu.Unlock()
		return nil
	}
	sub := &subscription{target: id}
	s.byID[id] = sub
	s.mu.Unlock()
	err := s.c.registration(ctx, func(sess *session) error { return s.watchMsg(ctx, sess, msgSubscribe, id) })
	if err != nil {
		s.mu.Lock()
		if s.byID[id] == sub {
			delete(s.byID, id)
		}
		s.mu.Unlock()
		return opError("subscribe", "", "", err)
	}
	return nil
}

// Unsubscribe ends a subscription made by path.
func (s *Subscriber) Unsubscribe(ctx context.Context, path string) error {
	s.mu.Lock()
	sub, ok := s.byPath[path]
	if !ok {
		s.mu.Unlock()
		return opError("unsubscribe", path, "", StatusNotFound)
	}
	delete(s.byPath, path)
	target := sub.target
	if target != 0 && s.byID[target] == sub {
		delete(s.byID, target)
	}
	s.mu.Unlock()
	if target == 0 {
		return nil
	}
	err := s.unsubscribeRaw(ctx, target)
	if errors.Is(err, StatusNotFound) {
		err = nil
	}
	return opError("unsubscribe", path, "", err)
}

// UnsubscribeID ends a subscription made by id.
func (s *Subscriber) UnsubscribeID(ctx context.Context, id uint32) error {
	s.mu.Lock()
	sub, ok := s.byID[id]
	if !ok || sub.path != "" {
		s.mu.Unlock()
		return opError("unsubscribe", "", "", StatusNotFound)
	}
	delete(s.byID, id)
	s.mu.Unlock()
	err := s.unsubscribeRaw(ctx, id)
	if errors.Is(err, StatusNotFound) {
		err = nil
	}
	return opError("unsubscribe", "", "", err)
}

// CloseOnDone closes the subscriber when ctx is done.
func (s *Subscriber) CloseOnDone(ctx context.Context) {
	context.AfterFunc(ctx, func() { s.Close() })
}

// Subscribe is a shortcut that creates a Subscriber with handler h and
// subscribes it to the object at path (which must exist). Close the
// returned subscriber to end the subscription.
//
// ctx bounds only the registration request, like the context of
// net.Dialer.DialContext: it does not govern the registration once it is
// established. The registration lasts until Close (or the connection is
// closed); use CloseOnDone to tie it to a context.
func (c *Conn) Subscribe(ctx context.Context, path string, h Handler, opts ...SubscriberOption) (*Subscriber, error) {
	defer c.holdDrain()() // one operation: no drain closes between its steps
	s, err := c.NewSubscriber(ctx, h, opts...)
	if err != nil {
		return nil, err
	}
	if h := c.opts.hooks.subscriberMade; h != nil {
		h()
	}
	if err := s.Subscribe(ctx, path); err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

// Close ends the subscriptions and removes the subscriber. It is
// idempotent; a closed subscriber is not restored after a reconnect. It
// does not wait for handlers and may be called from one: no new handler
// call starts after Close returns, one in progress may finish, and queued
// notifications are discarded. If the daemon does not answer within the
// request timeout, Close returns the error while the removal goes on; a
// further Close waits for it.
func (s *Subscriber) Close() error {
	s.withdraw()
	c := s.c
	ctx, cancel := c.withTimeout(context.Background())
	defer cancel()
	err := c.remove(ctx, &s.rm, s.op, func(ctx context.Context) error { return c.removeAnywhere(ctx, &s.bind) })
	return opError("subscriber close", "", "", err)
}

// unsubscribeRaw ends a subscription on the daemon side; a target that is
// already gone counts as unsubscribed.
func (s *Subscriber) unsubscribeRaw(ctx context.Context, target uint32) error {
	ctx, cancel := s.c.withTimeout(ctx)
	defer cancel()
	err := s.c.onCurrent(ctx, func(sess *session) error { return s.watchMsg(ctx, sess, msgUnsubscribe, target) })
	if errors.Is(err, StatusNotFound) {
		err = nil
	}
	return err
}

// prepare resets the subscriber's state for a new session: path
// subscriptions become pending and subscriptions made by id end.
func (s *Subscriber) prepare() []*subscription {
	s.mu.Lock()
	var ended []uint32
	for target, sub := range s.byID {
		if sub.path == "" {
			ended = append(ended, target)
		}
	}
	s.byID = make(map[uint32]*subscription)
	subs := make([]*subscription, 0, len(s.byPath))
	for _, sub := range s.byPath {
		sub.target = 0
		subs = append(subs, sub)
	}
	s.mu.Unlock()
	if fn := s.onRemove; fn != nil {
		for _, target := range ended {
			target := target
			s.queue.submit(func() {
				if !s.closed.Load() && !s.c.halted() {
					fn(target, "")
				}
			}, nil)
		}
	}
	return subs
}

// register creates the subscriber object on session sess.
func (s *Subscriber) register(ctx context.Context, sess *session) error {
	id, err := s.c.addObject(ctx, sess, "", nil, false, s)
	if err != nil {
		return err
	}
	s.bind.set(sess, id)
	return nil
}

// pathPending reports whether sub still needs subscribing on sess.
func (s *Subscriber) pathPending(sub *subscription) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.byPath[sub.path] == sub && sub.target == 0
}

func (s *Subscriber) watchMsg(ctx context.Context, sess *session, typ uint8, target uint32) error {
	id, ok := s.bind.idOn(sess)
	if !ok {
		return ErrNotRegistered
	}
	return s.c.do(ctx, exchange{
		typ:   typ,
		match: peerIs(0),
		sess:  sess,
		build: func(m *msgBuilder) error {
			m.u32(attrObjID, id)
			m.u32(attrTarget, target)
			return nil
		},
		handle: func(_ *session, m *message) (bool, error) {
			if m.typ != msgStatus {
				return false, nil
			}
			return true, replyStatus(m)
		},
	})
}

// deliver queues a notification (reader goroutine).
func (s *Subscriber) deliver(sess *session, m *message) {
	req := newIncoming(sess, m)
	data := m.attrs.data
	if s.closed.Load() {
		s.c.reply(sess, m, StatusNotFound)
		return
	}
	size := cost(len(data))
	if !s.c.reserve(size) {
		s.dropped.Add(1)
		s.c.stats.droppedNotifications.Add(1)
		s.c.reply(sess, m, s.c.opts.overloadStatus)
		return
	}
	run := func() {
		defer s.c.budget.give(size)
		if h := s.c.opts.hooks.afterTake; h != nil {
			h()
		}
		s.c.runHandler(s.handler, req, data, func() bool {
			// Not on a closed subscriber, and not for a session that has
			// ended since the notification arrived.
			if s.c.halted() {
				return false
			}
			if req.sess.isDead() {
				s.sessionGone(req)
				return false
			}
			if s.closed.Load() {
				req.refuse(StatusNotFound)
				return false
			}
			return true
		})
	}
	if res := s.queue.submitFrom(sess, run, func() {
		s.c.budget.give(size)
		if req.sess.isDead() {
			s.sessionGone(req)
		}
	}); res != submitted {
		s.c.budget.give(size)
		if res == submitFull {
			s.dropped.Add(1)
			s.c.stats.droppedNotifications.Add(1)
			s.c.reply(sess, m, s.c.opts.overloadStatus)
		} else {
			s.c.reply(sess, m, StatusNotFound)
		}
	}
}

// sessionGone accounts for a notification that is not handled because its
// session ended.
func (s *Subscriber) sessionGone(req *Request) {
	if s.c.closedCtx.Err() != nil || s.closed.Load() {
		return
	}
	if req.NoReply {
		s.dropped.Add(1)
		s.c.stats.droppedNotifications.Add(1)
		return
	}
	req.refuse(StatusNotFound) // counted as a dropped reply
}

// targetRemoved handles ubusd's notice that a target went away (reader
// goroutine).
func (s *Subscriber) targetRemoved(target uint32) {
	s.mu.Lock()
	sub, ok := s.byID[target]
	if !ok {
		s.mu.Unlock()
		return
	}
	delete(s.byID, target)
	sub.target = 0
	path := sub.path
	s.mu.Unlock()
	if fn := s.onRemove; fn != nil {
		s.queue.submit(func() {
			if !s.closed.Load() && !s.c.halted() {
				fn(target, path)
			}
		}, nil)
	}
}

// objectAdded re-subscribes pending path subscriptions (reader
// goroutine, via the object watcher).
func (s *Subscriber) objectAdded(path string) {
	s.mu.Lock()
	sub, ok := s.byPath[path]
	pending := ok && sub.target == 0
	s.mu.Unlock()
	if !pending {
		return
	}
	go func() {
		ctx, cancel := s.c.withTimeout(s.c.reconnectCtx)
		defer cancel()
		s.resync(ctx, sub)
	}()
}

// ensureWatcher registers the connection's internal listener for object
// registrations, used to restore path subscriptions.
func (c *Conn) ensureWatcher(ctx context.Context) error {
	c.watcherMu.Lock()
	defer c.watcherMu.Unlock()
	if c.watcher != nil {
		return nil
	}
	l := &Listener{c: c, patterns: []string{"ubus.object.add"}, internal: true, op: newCtxMutex()}
	l.handler = func(ev Event) {
		path, _ := ev.Data.String("path")
		if path == "" {
			return
		}
		c.reg.mu.Lock()
		subs := make([]*Subscriber, 0, len(c.reg.subscribers))
		for s := range c.reg.subscribers {
			subs = append(subs, s)
		}
		c.reg.mu.Unlock()
		for _, s := range subs {
			s.objectAdded(path)
		}
	}
	l.queue = newOrderedQueue(c.worker, c.opts.handlerQueue)
	if err := c.startListener(ctx, l); err != nil {
		return err
	}
	c.watcher = l
	return nil
}

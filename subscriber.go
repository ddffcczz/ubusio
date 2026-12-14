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
	// changes makes the subscription changes take turns. It is not op:
	// Close does not wait for them.
	changes ctxMutex
	rm      remover

	mu     sync.Mutex
	byPath map[string]*subscription
	byID   map[uint32]*subscription
	// leaving holds, by target, the removals started by Unsubscribe and
	// UnsubscribeID that are not over; the channel is closed then.
	leaving map[uint32]chan struct{}
}

type subscription struct {
	path   string // empty for subscriptions made by id
	target uint32 // 0 while pending
	// on is the session on which ubusd holds the subscription to target,
	// nil while it does not.
	on *session
	// claimed while the call that makes the subscription has not
	// returned: it may still be undone.
	claimed bool
	// queued while a retry waits for its turn.
	queued bool
	// sending is the target of the request under way for a path
	// subscription, 0 otherwise and once that target has gone away.
	sending uint32
	// failure is listed in RestoreStatus while retries of a failed attempt
	// to subscribe go on or have been given up, on the current session.
	failure *restoreItem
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
		changes: newCtxMutex(),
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
			_ = c.removeAnywhere(ctx, &s.bind)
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

// Subscribe subscribes to the object at path, which must exist (also if
// the path is already watched). ctx
// bounds only this request; the subscription lasts until Unsubscribe or
// Close.
func (s *Subscriber) Subscribe(ctx context.Context, path string) error {
	return s.subscribePath(ctx, path, false)
}

// Watch subscribes to the object at path as soon as it exists; it does
// not fail when the object is missing. If subscribing fails when the
// object appears, it is retried as set by WithRestoreRetry and listed in
// Conn.RestoreStatus until it succeeds.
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
	// One default timeout for all the steps.
	ctx, cancel := s.c.withTimeout(ctx)
	defer cancel()
	// Watch for the target appearing before looking it up, so that no
	// registration can slip between the two.
	if err := s.c.ensureWatcher(ctx); err != nil {
		return opError("subscribe", path, "", err)
	}
	sub := &subscription{path: path}
	err := s.add(ctx, sub, !pending, func(ctx context.Context, sess *session) error {
		if err := s.trySubscribeOn(ctx, sess, sub); err != nil {
			return err
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if !pending && sub.target == 0 {
			return StatusNotFound
		}
		return nil
	})
	return opError("subscribe", path, "", err)
}

// find returns the subscription that sub would duplicate; s.mu held.
func (s *Subscriber) find(sub *subscription) *subscription {
	if sub.path != "" {
		return s.byPath[sub.path]
	}
	return s.byID[sub.target]
}

// forget drops sub from the subscriber's state; s.mu held.
func (s *Subscriber) forget(sub *subscription) {
	switch {
	case s.find(sub) != sub:
	case sub.path != "":
		delete(s.byPath, sub.path)
	default:
		delete(s.byID, sub.target)
	}
}

// held reports whether ubusd holds a subscription to target for another
// subscription than sub, on session sess (nil: on any); s.mu held. ubusd
// would keep a second one for the same target and deliver everything
// twice, so a subscriber subscribes to a target once, whatever it was
// asked to by.
func (s *Subscriber) held(target uint32, sess *session, sub *subscription) bool {
	holds := func(o *subscription) bool {
		return o != nil && o != sub && o.target == target && o.on != nil && (sess == nil || o.on == sess)
	}
	if holds(s.byID[target]) {
		return true
	}
	for _, o := range s.byPath {
		if holds(o) {
			return true
		}
	}
	return false
}

// isSettledOnLocked reports whether sub needs no change on the live
// session (nil: none): ubusd holds it there or, unless active, it is
// pending. One held on an ended session does not count, also before a
// restore has reset it.
func (sub *subscription) isSettledOnLocked(live *session, active bool) bool {
	if live == nil {
		return false
	}
	if sub.target == 0 {
		return !active
	}
	return sub.on == live
}

// add makes the new subscription sub with subscribe, unless there is one
// already; with active, one that is still pending does not count and is
// tried first. The change is owned by the library like a registration (see
// ops.go): it holds s.changes, so that it never overlaps another change of the
// subscriber, a concurrent call for the same target waits for its
// outcome, and what it did for a caller that gave up is undone before the
// next change starts.
func (s *Subscriber) add(ctx context.Context, sub *subscription, active bool,
	subscribe func(ctx context.Context, sess *session) error) error {
	if err := s.c.registrable(); err != nil {
		return err
	}
	live, _ := s.c.liveSession()
	s.mu.Lock()
	if old := s.find(sub); old != nil && !old.claimed && old.isSettledOnLocked(live, active) {
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()
	var gaveUp bool // under s.mu
	err := s.c.create(ctx, creation{
		op: s.changes,
		run: func(ctx context.Context, sess *session) error {
			s.mu.Lock()
			switch {
			case s.closed.Load():
				s.mu.Unlock()
				return ErrClosed
			case gaveUp:
				s.mu.Unlock()
				return context.Canceled
			}
			if old := s.find(sub); old != nil {
				// Made by an earlier call.
				pending := active && old.target == 0
				s.mu.Unlock()
				if !pending {
					return nil
				}
				if err := s.trySubscribeOn(ctx, sess, old); err != nil {
					return err
				}
				s.mu.Lock()
				defer s.mu.Unlock()
				if old.target == 0 {
					return StatusNotFound
				}
				return nil
			}
			sub.claimed = true
			if sub.path != "" {
				s.byPath[sub.path] = sub
			} else {
				s.byID[sub.target] = sub
			}
			s.mu.Unlock()
			if h := s.c.opts.hooks.registering; h != nil {
				h()
			}
			err := subscribe(ctx, sess)
			if err != nil {
				s.mu.Lock()
				s.forget(sub)
				s.mu.Unlock()
			}
			return err
		},
		abandon: func() {
			s.mu.Lock()
			gaveUp = true
			s.forget(sub)
			s.mu.Unlock()
		},
		undo: func(_ context.Context, sess *session) {
			s.mu.Lock()
			target, made := sub.target, sub.on != nil
			s.mu.Unlock()
			if made {
				s.withdrawTarget(sess, target, sub)
			}
		},
	})
	if err == nil {
		s.mu.Lock()
		sub.claimed = false
		s.mu.Unlock()
	}
	return err
}

// withdrawTarget removes at ubusd what an attempt to make sub may have
// left there for target, unless another subscription of s holds it.
// s.changes is held, so no later subscription is sent before this removal.
func (s *Subscriber) withdrawTarget(sess *session, target uint32, sub *subscription) {
	s.mu.Lock()
	needed := s.held(target, sess, sub)
	s.mu.Unlock()
	if needed {
		return
	}
	ctx, cancel := s.c.cleanupContext(sess)
	defer cancel()
	_ = s.watchMsg(ctx, sess, msgUnsubscribe, target)
}

// subscribeTarget makes sub hold target on sess, sending a request only if
// no other subscription of s holds it. A request that fails without an
// answer of ubusd may have taken effect: it is undone. So is one that
// succeeds after sub was removed. A path subscription whose target goes
// away before it is recorded stays pending; s.changes held.
func (s *Subscriber) subscribeTarget(ctx context.Context, sess *session, target uint32, sub *subscription) error {
	// commit records that ubusd holds sub, unless it was removed.
	commit := func() bool {
		if s.find(sub) != sub {
			return false
		}
		sub.target, sub.on = target, sess
		return true
	}
	for {
		s.mu.Lock()
		if s.find(sub) != sub {
			s.mu.Unlock()
			return nil // unsubscribed or given up: nothing to send
		}
		if s.held(target, sess, sub) {
			commit()
			s.mu.Unlock()
			return nil
		}
		left := s.leaving[target]
		if left == nil {
			break // with s.mu held
		}
		s.mu.Unlock()
		// A removal of this target comes first.
		select {
		case <-left:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if sub.path != "" {
		sub.sending = target
	}
	s.mu.Unlock()
	err := s.watchMsg(ctx, sess, msgSubscribe, target)
	s.mu.Lock()
	// ubusd drops every subscription to a target that goes away.
	gone := sub.path != "" && sub.sending != target
	sub.sending = 0
	kept := err == nil && !gone && commit()
	s.mu.Unlock()
	if err != nil {
		if leftBehind(err) {
			s.withdrawTarget(sess, target, sub)
		}
		return err
	}
	if !kept && !gone {
		s.withdrawTarget(sess, target, sub)
	}
	return nil
}

// retry subscribes the pending path subscription sub, after the changes of
// the subscriber that are under way. A transient failure is retried like a
// restore (WithRestoreRetry) and listed in RestoreStatus meanwhile. Whoever
// starts it sets sub.queued; it stays set while the retry waits, so that a
// trigger meanwhile does not start a second one.
func (s *Subscriber) retry(sub *subscription) {
	for {
		sess, err := s.subscribeQueued(sub)
		attempt, isRetried := s.recordRetry(sub, sess, err)
		if !isRetried {
			return
		}
		// A session that ends takes the retries with it: the restore on
		// the next one subscribes again.
		if !s.c.pause(s.c.opts.restoreBackoff, attempt, sess.readerDone) {
			s.dequeue(sub)
			return
		}
	}
}

func (s *Subscriber) dequeue(sub *subscription) {
	s.mu.Lock()
	sub.queued = false
	s.mu.Unlock()
}

// subscribeQueued makes one attempt to subscribe sub. sess is the session
// it was made on, nil if it could not start.
func (s *Subscriber) subscribeQueued(sub *subscription) (sess *session, err error) {
	// The wait for a connection is bounded like that of a caller: in lazy
	// mode this attempt may be the one that dials.
	wctx, wcancel := s.c.withTimeout(s.c.reconnectCtx)
	defer wcancel()
	err = s.c.registration(wctx, func(on *session) error {
		if err := s.changes.Lock(s.c.reconnectCtx); err != nil {
			return err
		}
		defer s.changes.Unlock()
		// A trigger arriving from now on needs another attempt.
		sess = on
		s.dequeue(sub)
		ctx, cancel := s.c.withTimeout(s.c.reconnectCtx)
		defer cancel()
		return s.trySubscribeOn(ctx, on, sub)
	})
	if sess == nil {
		s.dequeue(sub)
	}
	return sess, err
}

// recordRetry records the outcome err of an attempt on sess to subscribe
// sub and decides whether this retry goes on, as attempt.
func (s *Subscriber) recordRetry(sub *subscription, sess *session, err error) (attempt int, isRetried bool) {
	c := s.c
	s.mu.Lock()
	failure := sub.failure
	if err == nil || sess == nil || sess.isDead() || s.closed.Load() ||
		s.byPath[sub.path] != sub || sub.target != 0 ||
		errors.Is(err, ErrConnectionLost) || errors.Is(err, ErrClosed) || errors.Is(err, ErrShuttingDown) {
		sub.failure = nil
		s.mu.Unlock()
		if failure != nil {
			c.dropRestoreFailures(failure)
		}
		return 0, false
	}
	if failure == nil {
		failure = &restoreItem{kind: "subscription", name: sub.path, alive: func() bool {
			return !s.closed.Load() && s.pathPending(sub)
		}}
		sub.failure = failure
	}
	// A trigger during the attempt has started another retry: that one
	// goes on.
	isTakenOver := sub.queued
	sub.queued = true
	s.mu.Unlock()
	attempt = failure.record(err)
	c.addRestoreFailure(failure)
	if isTakenOver {
		return 0, false
	}
	if attempt > c.opts.restoreAttempts || failure.status().GaveUp {
		failure.giveUp()
		s.dequeue(sub)
		return 0, false
	}
	return attempt, true
}

// trySubscribeOn subscribes the path subscription sub on sess if it is
// pending and its target exists; s.changes held.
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
	err = s.subscribeTarget(ctx, sess, target, sub)
	if errors.Is(err, StatusNotFound) {
		return nil // vanished again: pending
	}
	return err
}

// SubscribeID subscribes to the object with the given id. Such
// subscriptions end when the target goes away or the connection is
// re-established.
func (s *Subscriber) SubscribeID(ctx context.Context, id uint32) error {
	if s.closed.Load() {
		return opError("subscribe", "", "", ErrClosed)
	}
	defer s.c.holdDrain()() // Shutdown waits for a subscription under way
	sub := &subscription{target: id}
	err := s.add(ctx, sub, false, func(ctx context.Context, sess *session) error {
		return s.subscribeTarget(ctx, sess, id, sub)
	})
	return opError("subscribe", "", "", err)
}

// Unsubscribe ends a subscription made by path. ctx bounds only the wait:
// the removal at ubusd goes on after it ends.
func (s *Subscriber) Unsubscribe(ctx context.Context, path string) error {
	s.mu.Lock()
	sub, ok := s.byPath[path]
	if !ok {
		s.mu.Unlock()
		return opError("unsubscribe", path, "", StatusNotFound)
	}
	delete(s.byPath, path)
	// A subscription by id of the same target keeps what ubusd holds.
	if sub.target == 0 || s.held(sub.target, sub.on, sub) {
		s.mu.Unlock()
		return nil
	}
	wait := s.leave(ctx, sub.on, sub.target) // unlocks s.mu
	return opError("unsubscribe", path, "", wait())
}

// UnsubscribeID ends a subscription made by id. ctx bounds only the wait:
// the removal at ubusd goes on after it ends.
func (s *Subscriber) UnsubscribeID(ctx context.Context, id uint32) error {
	s.mu.Lock()
	sub, ok := s.byID[id]
	if !ok {
		s.mu.Unlock()
		return opError("unsubscribe", "", "", StatusNotFound)
	}
	delete(s.byID, id)
	// One that ubusd has not confirmed yet is removed by the call that
	// is making it.
	if sub.on == nil || s.held(id, sub.on, sub) {
		s.mu.Unlock()
		return nil
	}
	wait := s.leave(ctx, sub.on, id) // unlocks s.mu
	return opError("unsubscribe", "", "", wait())
}

// leave removes at ubusd the subscription to target held on session on.
// Like other removals it is the library's (see ops.go): it is carried
// through whatever happens to ctx, which, with the default request
// timeout, bounds only the returned wait. No later subscription to target
// is sent before it is over. s.mu is held on entry and released.
func (s *Subscriber) leave(ctx context.Context, on *session, target uint32) (wait func() error) {
	c := s.c
	done := make(chan struct{})
	if s.leaving == nil {
		s.leaving = make(map[uint32]chan struct{})
	}
	s.leaving[target] = done
	s.mu.Unlock()
	finish := func() {
		s.mu.Lock()
		if s.leaving[target] == done {
			delete(s.leaving, target)
		}
		s.mu.Unlock()
		close(done)
	}
	var result error // valid once done is closed
	opctx, cancel := c.opContext(ctx)
	if !c.spawn(func() {
		defer cancel()
		defer finish()
		err := s.watchMsg(opctx, on, msgUnsubscribe, target)
		// A target, session or subscriber that is gone has no
		// subscription left.
		if !errors.Is(err, StatusNotFound) && !errors.Is(err, ErrConnectionLost) &&
			!errors.Is(err, ErrClosed) && !on.isDead() && !s.closed.Load() {
			result = err
		}
	}) {
		// The connection is closed.
		cancel()
		finish()
	}
	return func() error {
		ctx, cancel := c.withTimeout(ctx)
		defer cancel()
		select {
		case <-done:
			return result
		case <-ctx.Done():
		}
		select {
		case <-done:
			return result
		default:
			return ctx.Err()
		}
	}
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
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()
	s, err := c.NewSubscriber(ctx, h, opts...)
	if err != nil {
		return nil, err
	}
	if h := c.opts.hooks.subscriberMade; h != nil {
		h()
	}
	if err := s.Subscribe(ctx, path); err != nil {
		s.close(ctx)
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
	ctx, cancel := s.c.withTimeout(context.Background())
	defer cancel()
	return s.close(ctx)
}

// close is Close waiting no longer than ctx; the removal goes on.
func (s *Subscriber) close(ctx context.Context) error {
	s.withdraw()
	c := s.c
	err := c.remove(ctx, &s.rm, s.op, func(ctx context.Context) error { return c.removeAnywhere(ctx, &s.bind) })
	return opError("subscriber close", "", "", err)
}

// prepare resets the subscriber's state for a new session: path
// subscriptions become pending and subscriptions made by id end.
func (s *Subscriber) prepare() []*subscription {
	s.mu.Lock()
	var ended []uint32
	for target := range s.byID {
		ended = append(ended, target)
	}
	s.byID = make(map[uint32]*subscription)
	subs := make([]*subscription, 0, len(s.byPath))
	for _, sub := range s.byPath {
		sub.target, sub.on, sub.failure = 0, nil, nil
		subs = append(subs, sub)
	}
	s.mu.Unlock()
	if fn := s.onRemove; fn != nil {
		for _, target := range ended {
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

// targets lists the subscribed targets.
func (s *Subscriber) targets() []uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	set := make(map[uint32]bool, len(s.byID))
	for id := range s.byID {
		set[id] = true
	}
	for _, sub := range s.byPath {
		if sub.target != 0 {
			set[sub.target] = true
		}
	}
	ids := make([]uint32, 0, len(set))
	for id := range set {
		ids = append(ids, id)
	}
	return ids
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
	_, ok := s.byID[target]
	delete(s.byID, target)
	path := ""
	for p, sub := range s.byPath {
		// Recorded, or about to be.
		if sub.target == target || sub.sending == target {
			sub.target, sub.on, sub.sending = 0, nil, 0
			path, ok = p, true
		}
	}
	s.mu.Unlock()
	if !ok {
		return
	}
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
	if !ok || sub.target != 0 || sub.queued {
		s.mu.Unlock()
		return
	}
	sub.queued = true
	s.mu.Unlock()
	if !s.c.spawn(func() { s.retry(sub) }) {
		s.dequeue(sub)
	}
}

// ensureWatcher registers the connection's internal listener for object
// registrations, used to restore path subscriptions.
func (c *Conn) ensureWatcher(ctx context.Context) error {
	if err := c.watcherMu.Lock(ctx); err != nil {
		return err
	}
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

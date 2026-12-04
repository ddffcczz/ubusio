package ubusio

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"

	"github.com/ddffcczz/ubusio/blobmsg"
)

// Event is a ubus event.
type Event struct {
	Type string
	Data blobmsg.Table
}

// Listener receives events matching its patterns. Events are delivered
// to its handler one at a time, in arrival order.
type Listener struct {
	c        *Conn
	patterns []string
	handler  func(Event)
	queue    *orderedQueue
	internal bool // handled on the reader goroutine (library use)

	bind    bound
	dropped atomic.Uint64
	closed  atomic.Bool
	op      ctxMutex // see ops.go
	rm      remover
}

// Listen registers handler for events whose type matches one of the
// patterns. A pattern is an exact event type or a prefix followed by
// '*'; "*" matches every event. ubusd does not deliver events to the
// connection that sent them.
//
// When the handler falls behind by more than the handler queue size
// (see WithHandlerWorkers), further events are dropped and counted
// (see Dropped).
//
// ctx bounds only the registration request, like the context of
// net.Dialer.DialContext: it does not govern the registration once it is
// established. The registration lasts until Close (or the connection is
// closed); use CloseOnDone to tie it to a context.
func (c *Conn) Listen(ctx context.Context, handler func(Event), patterns ...string) (*Listener, error) {
	if handler == nil || len(patterns) == 0 {
		return nil, opError("listen", "", "", errors.New("handler and at least one pattern required"))
	}
	for _, p := range patterns {
		// ubusd before 2025 mishandles empty patterns: never send one.
		if !validName(p) {
			return nil, opError("listen", p, "", ErrInvalidName)
		}
	}
	l := &Listener{c: c, patterns: append([]string(nil), patterns...), handler: handler, op: newCtxMutex()}
	l.queue = newOrderedQueue(c.worker, c.opts.handlerQueue)
	if err := c.startListener(ctx, l); err != nil {
		l.queue.close()
		return nil, err
	}
	return l, nil
}

func (c *Conn) startListener(ctx context.Context, l *Listener) error {
	err := c.create(ctx, creation{
		op: l.op,
		run: func(ctx context.Context, s *session) error {
			if err := l.register(ctx, s); err != nil {
				return err
			}
			c.reg.mu.Lock()
			c.reg.listeners[l] = struct{}{}
			c.reg.mu.Unlock()
			return nil
		},
		abandon: l.withdraw,
		undo: func(ctx context.Context, _ *session) {
			l.withdraw()
			_ = c.removeAnywhere(ctx, &l.bind)
		},
		quiesce: func(ctx context.Context, s *session) { _ = c.removeBound(ctx, s, &l.bind) },
	})
	return opError("listen", strings.Join(l.patterns, ","), "", err)
}

// withdraw closes the listener locally. It does not block.
func (l *Listener) withdraw() {
	l.closed.Store(true)
	if l.queue != nil {
		l.queue.close()
	}
	l.c.reg.mu.Lock()
	delete(l.c.reg.listeners, l)
	l.c.reg.mu.Unlock()
}

// register creates the listener object and registers its patterns on
// session s.
func (l *Listener) register(ctx context.Context, s *session) error {
	c := l.c
	id, err := c.addObject(ctx, s, "", nil, false, l)
	if err != nil {
		return err
	}
	for _, p := range l.patterns {
		err := c.invokeSystem(ctx, s, "register", blobmsg.Table{
			{Name: "object", Value: int32(id)},
			{Name: "pattern", Value: p},
		})
		if err != nil {
			cctx, cancel := c.cleanupContext(s)
			defer cancel()
			_ = c.removeObject(cctx, s, id)
			return err
		}
	}
	l.bind.set(s, id)
	return nil
}

// Dropped returns the number of events dropped because the handler
// could not keep up.
func (l *Listener) Dropped() uint64 { return l.dropped.Load() }

// CloseOnDone closes the listener when ctx is done.
func (l *Listener) CloseOnDone(ctx context.Context) {
	context.AfterFunc(ctx, func() { l.Close() })
}

// Close stops event delivery. It is idempotent; a closed listener is not
// restored after a reconnect. It does not wait for the handler and may be
// called from it: no new handler call starts after Close returns, one in
// progress may finish, and queued events are discarded. If the daemon
// does not answer within the request timeout, Close returns the error
// while the removal goes on; a further Close waits for it.
func (l *Listener) Close() error {
	l.withdraw()
	c := l.c
	ctx, cancel := c.withTimeout(context.Background())
	defer cancel()
	err := c.remove(ctx, &l.rm, l.op, func(ctx context.Context) error { return c.removeAnywhere(ctx, &l.bind) })
	return opError("listen close", "", "", err)
}

func (l *Listener) deliver(s *session, m *message) {
	if l.closed.Load() {
		return
	}
	typ := m.attrs.method
	data := m.attrs.data
	handle := func() {
		t, err := l.c.decoder.DecodeTable(data)
		if err != nil || l.closed.Load() || l.c.halted() {
			return
		}
		l.handler(Event{Type: typ, Data: t})
	}
	if l.internal {
		handle()
		return
	}
	size := cost(len(data))
	if !l.c.reserve(size) {
		l.dropped.Add(1)
		l.c.stats.droppedEvents.Add(1)
		return
	}
	if res := l.queue.submit(func() { defer l.c.budget.give(size); handle() }, func() { l.c.budget.give(size) }); res != submitted {
		l.c.budget.give(size)
		if res == submitFull {
			l.dropped.Add(1)
			l.c.stats.droppedEvents.Add(1)
		}
	}
}

// Send emits an event. data is encoded like call arguments; nil sends an
// empty table. Event types starting with "ubus." are reserved by ubusd.
func (c *Conn) Send(ctx context.Context, typ string, data any) error {
	if !validName(typ) {
		return opError("send", typ, "", ErrInvalidName)
	}
	done, err := c.admit(ctx)
	if err != nil {
		return opError("send", typ, "", err)
	}
	defer done()
	// Validate that data is table-like before embedding it.
	if _, err := blobmsg.Marshal(data); err != nil {
		return opError("send", typ, "", err)
	}
	if data == nil {
		data = blobmsg.Table{}
	}
	err = c.invokeSystem(ctx, nil, "send", blobmsg.Table{
		{Name: "id", Value: typ},
		{Name: "data", Value: data},
	})
	return opError("send", typ, "", err)
}

// invokeSystem calls a method of ubusd's built-in event object. The
// data attribute is always present: ubusd releases before mid-2021
// crash on event requests without it.
func (c *Conn) invokeSystem(ctx context.Context, s *session, method string, args blobmsg.Table) error {
	return c.invokeInternal(ctx, s, systemObjectEvent, method, args)
}

// invokeInternal calls a method of one of ubusd's built-in objects (the
// event object, the monitor object).
func (c *Conn) invokeInternal(ctx context.Context, s *session, obj uint32, method string, args blobmsg.Table) error {
	return c.do(ctx, exchange{
		typ:   msgInvoke,
		peer:  obj,
		match: peerIs(obj),
		sess:  s,
		build: func(m *msgBuilder) error {
			m.u32(attrObjID, obj)
			m.str(attrMethod, method)
			return m.nested(attrData, func(b []byte) ([]byte, error) { return blobmsg.AppendTable(b, args) })
		},
		handle: func(_ *session, m *message) (bool, error) {
			if m.typ != msgStatus {
				return false, nil
			}
			return true, replyStatus(m)
		},
	})
}

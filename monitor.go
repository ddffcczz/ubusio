package ubusio

import (
	"context"
	"encoding/binary"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/ddffcczz/ubusio/blobmsg"
	"github.com/ddffcczz/ubusio/internal/blob"
)

// MessageType is the type of a ubus protocol message.
type MessageType uint8

// Message types, as reported by the monitor.
const (
	MessageHello        MessageType = msgHello
	MessageStatus       MessageType = msgStatus
	MessageData         MessageType = msgData
	MessagePing         MessageType = msgPing
	MessageLookup       MessageType = msgLookup
	MessageInvoke       MessageType = msgInvoke
	MessageAddObject    MessageType = msgAddObject
	MessageRemoveObject MessageType = msgRemoveObject
	MessageSubscribe    MessageType = msgSubscribe
	MessageUnsubscribe  MessageType = msgUnsubscribe
	MessageNotify       MessageType = msgNotify
)

var messageNames = [...]string{"hello", "status", "data", "ping", "lookup", "invoke",
	"add_object", "remove_object", "subscribe", "unsubscribe", "notify"}

// String returns the name used by `ubus monitor`, or the number for
// unknown types.
func (t MessageType) String() string {
	if int(t) < len(messageNames) {
		return messageNames[t]
	}
	return "type " + itoa(int(t))
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for ; n > 0; n /= 10 {
		i--
		b[i] = byte('0' + n%10)
	}
	return string(b[i:])
}

// ErrMonitorActive is returned by Monitor when the connection already
// has an active monitor: ubusd keeps one monitor registration per client.
var ErrMonitorActive = errors.New("ubusio: a monitor is already active on this connection")

// MonitorEvent is one message ubusd received from or sent to a client,
// as reported to a monitor. It carries the message header and the
// decoded attributes; fields of attributes the message did not have are
// zero.
type MonitorEvent struct {
	// Seq is ubusd's per-monitor sequence number of this report. Gaps
	// mean that ubusd dropped reports for this client (see Missed).
	Seq uint16
	// Client is the id of the client whose connection carried the
	// message.
	Client uint32
	// ToClient is true for messages ubusd sent to Client and false for
	// messages it received from Client (UBUS_MONITOR_SEND).
	ToClient bool
	// Type is the message type.
	Type MessageType
	// MsgSeq and Peer are the sequence number and peer fields of the
	// message header.
	MsgSeq uint16
	Peer   uint32

	// Decoded message attributes.
	Path       string
	ObjectID   uint32
	Method     string
	ObjectType uint32
	Target     uint32
	User       string
	Group      string
	Active     bool
	NoReply    bool
	// Status is valid when HasStatus is set.
	Status    Status
	HasStatus bool
	// Data is the decoded UBUS_ATTR_DATA table (call arguments, reply
	// or event data) and Signature the decoded object signature.
	Data      blobmsg.Table
	Signature blobmsg.Table

	// Raw is the undecoded attribute block of the message. It belongs to
	// the handler.
	Raw []byte
	// Err is set when the message attributes could not be decoded (the
	// content of a message is not validated by ubusd before it is
	// reported); only the header fields and Raw are valid then.
	Err error
}

// MonitorDirection selects the messages a monitor reports.
type MonitorDirection uint8

// Monitor directions.
const (
	MonitorBoth       MonitorDirection = iota
	MonitorToClient                    // only messages sent by ubusd
	MonitorFromClient                  // only messages received by ubusd
)

// MonitorOption configures Monitor. Filters are applied locally: ubusd
// reports everything to a monitor.
type MonitorOption func(*Monitor)

// MonitorTypes reports only messages of the given types. Repeated use adds
// types; without arguments it does nothing.
func MonitorTypes(types ...MessageType) MonitorOption {
	return func(m *Monitor) {
		// Repeated options add up; without types the option is a no-op.
		for _, t := range types {
			m.types[t] = true
			m.filterTypes = true
		}
	}
}

// MonitorOnly reports only one direction.
func MonitorOnly(d MonitorDirection) MonitorOption { return func(m *Monitor) { m.dir = d } }

// MonitorExcludeSelf skips messages carried by this connection itself,
// which avoids a feedback loop when the handler makes calls.
func MonitorExcludeSelf() MonitorOption { return func(m *Monitor) { m.excludeSelf = true } }

// Monitor is a registration for ubusd's traffic monitor, the interface
// behind `ubus monitor`. See Conn.Monitor.
type Monitor struct {
	c       *Conn
	handler func(MonitorEvent)
	queue   *orderedQueue

	types       [256]bool
	filterTypes bool
	dir         MonitorDirection
	excludeSelf bool

	bind    bound
	dropped atomic.Uint64
	missed  atomic.Uint64
	closed  atomic.Bool
	// queued is the data (with overhead) of reports waiting for the
	// handler, bounded by limit so that a flood of monitored traffic
	// cannot use the whole connection budget.
	queued atomic.Int64
	limit  int64

	rm remover

	seqMu   sync.Mutex
	seqSess *session
	lastSeq uint16
}

// Monitor asks ubusd to report all messages it receives and sends, to
// handler, one at a time in arrival order. ubusd allows this only to
// clients running as root (uid and gid 0); others get
// StatusPermissionDenied. The reports contain all call arguments and
// replies on the bus: treat them as sensitive.
//
// ubusd keeps one monitor per client, so a connection can have one
// active Monitor; further calls return ErrMonitorActive until it is
// closed. The monitor is restored after a reconnect like listeners are.
//
// When the handler falls behind by more than the handler queue size
// (see WithHandlerWorkers) or the memory budget is exhausted, reports
// are dropped and counted (see Dropped). Reports that ubusd itself
// dropped are detected by gaps in the sequence (see Missed). A report
// of a message the handler generates may follow immediately: use
// MonitorExcludeSelf to avoid feedback.
//
// Reports waiting for the handler use at most a quarter of the memory
// budget (see WithMemoryBudget), the rest are dropped, so that a flood of
// monitored traffic leaves room for calls. Handler panics are recovered
// and dropped. A monitor shares the worker pool and reader with the
// connection's other work: use a dedicated Conn for it.
//
// ctx bounds only the registration request; the registration lasts
// until Close (or the connection is closed).
func (c *Conn) Monitor(ctx context.Context, handler func(MonitorEvent), opts ...MonitorOption) (*Monitor, error) {
	if handler == nil {
		return nil, opError("monitor", "", "", errors.New("handler required"))
	}
	m := &Monitor{c: c, handler: handler}
	for _, o := range opts {
		o(m)
	}
	m.queue = newOrderedQueue(c.worker, c.opts.handlerQueue)
	// A quarter of the connection budget, raised to one maximum-size
	// message if that is at most half of it: a monitor sees traffic of
	// all clients.
	m.limit = c.budget.limit / 4
	if min := int64(DefaultMaxMessageSize + readSlack); m.limit < min && min <= c.budget.limit/2 {
		m.limit = min
	}
	err := c.create(ctx, creation{
		op:  c.monOp,
		run: m.claim,
		abandon: func() {
			m.closed.Store(true)
			m.queue.close()
		},
		undo:    func(ctx context.Context, _ *session) { _ = m.removeLocked(ctx) },
		quiesce: func(ctx context.Context, _ *session) { _ = m.removeLocked(ctx) },
	})
	if err != nil {
		m.queue.close()
		return nil, opError("monitor", "", "", err)
	}
	return m, nil
}

// claim takes the connection's monitor slot and enables monitoring on
// session s; c.monOp held. The slot of a closed monitor whose removal is
// still due is taken over after removing it.
func (m *Monitor) claim(ctx context.Context, s *session) error {
	c := m.c
	if m.closed.Load() {
		return ErrClosed // abandoned before it started
	}
	c.reg.mu.Lock()
	old := c.reg.monitor
	c.reg.mu.Unlock()
	if old != nil {
		if !old.closed.Load() {
			return ErrMonitorActive
		}
		if err := old.removeLocked(ctx); err != nil {
			return err
		}
	}
	c.setMonitor(m)
	err := m.registerLocked(ctx, s)
	if err != nil {
		c.setMonitor(nil)
	}
	return err
}

// setMonitor sets the slot; c.monOp held.
func (c *Conn) setMonitor(m *Monitor) {
	c.reg.mu.Lock()
	c.reg.monitor = m
	c.reg.mu.Unlock()
}

// registerLocked enables monitoring on session s; c.monOp held. The
// binding is set first: reports follow the reply of ubusd immediately.
func (m *Monitor) registerLocked(ctx context.Context, s *session) error {
	c := m.c
	m.seqMu.Lock()
	m.seqSess, m.lastSeq = s, 0
	m.seqMu.Unlock()
	m.bind.set(s, systemObjectMonitor)
	s.bigMonitor.Store(true)
	err := c.invokeInternal(ctx, s, systemObjectMonitor, "add", nil)
	if err == nil {
		return nil
	}
	m.bind.clear()
	_, isStatus := errors.AsType[Status](err)
	switch {
	case isStatus:
		s.bigMonitor.Store(false) // refused: no reports will come
	case !s.isDead():
		// ubusd may have accepted the request: take the monitor away
		// again, still under monOp so that it cannot remove a later
		// registration.
		cctx, cancel := c.cleanupContext(s)
		defer cancel()
		_ = c.removeMonitor(cctx, s)
	}
	return err
}

// removeMonitor disables monitoring on session s; c.monOp held.
func (c *Conn) removeMonitor(ctx context.Context, s *session) error {
	err := c.invokeInternal(ctx, s, systemObjectMonitor, "remove", nil)
	if err == nil {
		s.bigMonitor.Store(false)
	}
	return err
}

// removeLocked removes the monitor from ubusd if it is registered on a
// live session and, if it is closed, frees the slot once that is done;
// c.monOp held.
func (m *Monitor) removeLocked(ctx context.Context) error {
	c := m.c
	var err error
	if v := m.bind.p.Load(); v != nil && !v.s.isDead() {
		err = c.removeMonitor(ctx, v.s)
	}
	if leftBehind(err) {
		return err
	}
	m.bind.clear()
	c.reg.mu.Lock()
	if c.reg.monitor == m && m.closed.Load() {
		c.reg.monitor = nil
	}
	c.reg.mu.Unlock()
	return err
}

// Dropped returns the number of reports dropped locally because the
// handler could not keep up.
func (m *Monitor) Dropped() uint64 { return m.dropped.Load() }

// Missed returns the number of reports ubusd did not deliver, detected
// by gaps in its sequence numbers (it drops messages for clients whose
// output queue is full).
func (m *Monitor) Missed() uint64 { return m.missed.Load() }

// CloseOnDone closes the monitor when ctx is done.
func (m *Monitor) CloseOnDone(ctx context.Context) {
	context.AfterFunc(ctx, func() { m.Close() })
}

// Close stops monitoring. It is idempotent; a closed monitor is not
// restored after a reconnect. It does not wait for the handler and may be
// called from it: no new handler call starts after Close returns, one in
// progress may finish, and queued reports are discarded. If the daemon
// does not answer within the request timeout, Close returns the error
// while the removal goes on; a further Close waits for it.
func (m *Monitor) Close() error {
	m.closed.Store(true)
	m.queue.close()
	c := m.c
	ctx, cancel := c.withTimeout(context.Background())
	defer cancel()
	return opError("monitor close", "", "", c.remove(ctx, &m.rm, c.monOp, m.removeLocked))
}

// monitor attribute ids (enum ubus_monitor_attr; they start at 0).
const (
	monClient = iota
	monPeer
	monSend
	monSeq
	monType
	monData
	monMax
)

// monitorFrame is the parsed outer layer of a monitor message.
type monitorFrame struct {
	seq    uint16
	client uint32
	peer   uint32
	msgSeq uint16
	typ    MessageType
	send   bool
	data   []byte
	body   []byte
}

func parseMonitor(h header, body []byte) (monitorFrame, bool) {
	f := monitorFrame{seq: h.seq, body: body}
	var has [monMax]bool
	err := blob.Walk(body, func(a blob.Attr) error {
		if int(a.ID) >= monMax || has[a.ID] {
			return nil
		}
		d := a.Data
		switch a.ID {
		case monClient, monPeer, monSeq, monType:
			if len(d) != 4 {
				return errors.New("bad int32 attribute")
			}
			v := binary.BigEndian.Uint32(d)
			switch a.ID {
			case monClient:
				f.client = v
			case monPeer:
				f.peer = v
			case monSeq:
				f.msgSeq = uint16(v)
			case monType:
				if v > 0xff {
					return errors.New("bad message type")
				}
				f.typ = MessageType(v)
			}
		case monSend:
			if len(d) != 1 {
				return errors.New("bad int8 attribute")
			}
			f.send = d[0] != 0
		case monData:
			f.data = d
		}
		has[a.ID] = true
		return nil
	})
	if err != nil || !has[monClient] || !has[monPeer] || !has[monSend] || !has[monType] || !has[monData] {
		return monitorFrame{}, false
	}
	return f, true
}

// monitorMessage routes a monitor message to the active monitor. It
// runs on the reader goroutine and must not block. Malformed reports
// are ignored.
func (c *Conn) monitorMessage(s *session, h header, body []byte) {
	c.reg.mu.Lock()
	m := c.reg.monitor
	c.reg.mu.Unlock()
	if m == nil || m.closed.Load() {
		return
	}
	if _, ok := m.bind.idOn(s); !ok {
		return
	}
	m.deliver(s, h, body)
}

func (m *Monitor) deliver(s *session, h header, body []byte) {
	m.seqMu.Lock()
	if m.seqSess != s {
		m.seqMu.Unlock()
		return
	}
	gap := h.seq - m.lastSeq - 1
	m.lastSeq = h.seq
	m.seqMu.Unlock()
	if gap != 0 {
		m.missed.Add(uint64(gap))
	}
	f, ok := parseMonitor(h, body)
	if !ok {
		return
	}
	if m.filterTypes && !m.types[f.typ] {
		return
	}
	if (m.dir == MonitorToClient && !f.send) || (m.dir == MonitorFromClient && f.send) {
		return
	}
	if m.excludeSelf && f.client == s.id {
		return
	}
	c := m.c
	size := cost(len(body))
	if m.queued.Add(int64(size)) > m.limit {
		m.queued.Add(-int64(size))
		m.drop()
		return
	}
	if !c.reserve(size) {
		m.queued.Add(-int64(size))
		m.drop()
		return
	}
	release := func() { c.budget.give(size); m.queued.Add(-int64(size)) }
	if res := m.queue.submit(func() { defer release(); m.handle(f) }, release); res != submitted {
		release()
		if res == submitFull {
			m.drop()
		}
	}
}

func (m *Monitor) drop() {
	m.dropped.Add(1)
	m.c.stats.droppedMonitor.Add(1)
}

func (m *Monitor) handle(f monitorFrame) {
	if m.closed.Load() {
		return
	}
	defer func() { _ = recover() }() // a panicking handler must not kill the process
	ev := m.c.decodeMonitor(f)
	if m.closed.Load() || m.c.halted() {
		return
	}
	m.handler(ev)
}

func (c *Conn) decodeMonitor(f monitorFrame) MonitorEvent {
	ev := MonitorEvent{Seq: f.seq, Client: f.client, ToClient: f.send, Type: f.typ,
		MsgSeq: f.msgSeq, Peer: f.peer, Raw: f.data}
	a, err := parseAttrs(f.data)
	if err != nil {
		ev.Err = err
		return ev
	}
	ev.Path, ev.ObjectID, ev.Method, ev.ObjectType = a.objPath, a.objID, a.method, a.objType
	ev.Target, ev.User, ev.Group, ev.Active, ev.NoReply = a.target, a.user, a.group, a.active, a.noReply
	if a.has[attrStatus] {
		ev.Status, ev.HasStatus = Status(a.status), true
	}
	if a.has[attrData] {
		if ev.Data, err = c.decoder.DecodeTable(a.data); err != nil {
			ev.Err = err
			ev.Data = nil
			return ev
		}
	}
	if a.has[attrSignature] {
		if ev.Signature, err = c.decoder.DecodeTable(a.signature); err != nil {
			ev.Err = err
			ev.Data, ev.Signature = nil, nil
		}
	}
	return ev
}

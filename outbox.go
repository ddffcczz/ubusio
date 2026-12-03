package ubusio

import (
	"context"
	"sync"
	"time"
)

// outboxLimit bounds the status replies the library owes and has not yet
// written on a session.
const outboxLimit = 256

// outbox queues the status replies the library itself owes (requests
// refused, unknown methods, overload, calls discarded by Object.Remove).
// They are written by one goroutine per session, so that the reader never
// blocks on a write and a forced close never waits for the peer to read.
//
// Queued replies are not outstanding work: Shutdown waits for them with a
// flush once the work is done. A reply that is not written, because the
// queue was full, the session ended or the write failed, is counted
// exactly once in Stats.DroppedReplies.
type outbox struct {
	mu     sync.Mutex
	items  []outItem
	frames int // queued replies (barriers excluded)
	closed bool
	wake   chan struct{}
}

// outItem is a reply frame or a barrier closed when everything queued
// before it has been dealt with.
type outItem struct {
	frame   []byte
	barrier chan struct{}
}

func (s *session) signalOutbox() {
	select {
	case s.out.wake <- struct{}{}:
	default:
	}
}

// sendReply queues a reply frame without blocking.
func (s *session) sendReply(frame []byte) {
	o := &s.out
	o.mu.Lock()
	if o.closed || o.frames >= outboxLimit {
		o.mu.Unlock()
		s.c.stats.droppedReplies.Add(1)
		return
	}
	o.items = append(o.items, outItem{frame: frame})
	o.frames++
	o.mu.Unlock()
	s.signalOutbox()
}

// flush waits until every reply queued before the call has been written
// or dropped.
func (s *session) flush(ctx context.Context) error {
	o := &s.out
	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		return nil
	}
	b := make(chan struct{})
	o.items = append(o.items, outItem{barrier: b})
	o.mu.Unlock()
	s.signalOutbox()
	select {
	case <-b:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-s.deadCh:
		return nil
	}
}

// next takes the oldest queued item.
func (o *outbox) next() (outItem, bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if len(o.items) == 0 {
		return outItem{}, false
	}
	it := o.items[0]
	o.items[0] = outItem{}
	o.items = o.items[1:]
	if it.frame != nil {
		o.frames--
	}
	return it, true
}

// writeLoop writes the queued replies until the session ends.
func (s *session) writeLoop() {
	defer s.c.writers.Done()
	defer s.discardReplies()
	for {
		select {
		case <-s.out.wake:
		case <-s.deadCh:
			return
		}
		for !s.isDead() {
			it, ok := s.out.next()
			if !ok {
				break
			}
			if it.barrier != nil {
				close(it.barrier)
				continue
			}
			if h := s.c.opts.hooks.beforeReply; h != nil {
				h()
			}
			// Bounded by the write timeout; closing the session
			// interrupts it.
			if s.write(context.Background(), time.Time{}, it.frame, nil) != nil {
				s.c.stats.droppedReplies.Add(1)
			}
		}
	}
}

// discardReplies drops what was not written when the session ended.
func (s *session) discardReplies() {
	o := &s.out
	o.mu.Lock()
	o.closed = true
	items := o.items
	o.items, o.frames = nil, 0
	o.mu.Unlock()
	for _, it := range items {
		if it.barrier != nil {
			close(it.barrier)
			continue
		}
		s.c.stats.droppedReplies.Add(1)
	}
}

// statusFrame builds the final status of a request.
func (c *Conn) statusFrame(seq uint16, peer, obj uint32, st Status) []byte {
	m := newMsg(msgStatus, seq, peer)
	m.u32(attrObjID, obj)
	m.u32(attrStatus, uint32(st))
	f, err := m.finish(c.opts.maxMessageSize)
	if err != nil {
		return nil
	}
	return f
}

// reply queues a status reply to an incoming request, if it expects one.
func (c *Conn) reply(s *session, m *message, st Status) {
	if m.attrs.noReply || m.peer == 0 {
		return
	}
	if f := c.statusFrame(m.seq, m.peer, m.attrs.objID, st); f != nil {
		s.sendReply(f)
	}
}

// refuse completes a request that will never reach its handler.
func (r *Request) refuse(st Status) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.done {
		return
	}
	r.done = true
	if r.NoReply || r.CallerID == 0 {
		return
	}
	if f := r.sess.c.statusFrame(r.seq, r.CallerID, r.objID, st); f != nil {
		r.sess.sendReply(f)
	}
}

package ubusio

import (
	"context"
	"sync"
)

// changeSignal wakes everyone waiting for the next change of the state guarded by its owner's mutex.
type changeSignal struct{ ch chan struct{} }

func (s *changeSignal) nextLocked() <-chan struct{} {
	if s.ch == nil {
		s.ch = make(chan struct{})
	}
	return s.ch
}

func (s *changeSignal) broadcastLocked() {
	if s.ch != nil {
		close(s.ch)
		s.ch = nil
	}
}

// rwSem is a reader/writer lock whose acquisition honours a context, so
// that nothing waits for it without a bound. Waiting writers block new
// readers.
type rwSem struct {
	mu             sync.Mutex
	readers        int
	writer         bool
	waitingWriters int
	changed        changeSignal
}

func (l *rwSem) tryRLock() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.writer || l.waitingWriters > 0 {
		return false
	}
	l.readers++
	return true
}

func (l *rwSem) RLock(ctx context.Context) error {
	for {
		l.mu.Lock()
		if !l.writer && l.waitingWriters == 0 {
			l.readers++
			l.mu.Unlock()
			return nil
		}
		ch := l.changed.nextLocked()
		l.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (l *rwSem) RUnlock() {
	l.mu.Lock()
	l.readers--
	if l.readers == 0 {
		l.changed.broadcastLocked()
	}
	l.mu.Unlock()
}

func (l *rwSem) Lock(ctx context.Context) error {
	l.mu.Lock()
	l.waitingWriters++
	for l.writer || l.readers > 0 {
		ch := l.changed.nextLocked()
		l.mu.Unlock()
		select {
		case <-ch:
			l.mu.Lock()
		case <-ctx.Done():
			l.mu.Lock()
			l.waitingWriters--
			l.changed.broadcastLocked() // readers held back by this writer may go
			l.mu.Unlock()
			return ctx.Err()
		}
	}
	l.waitingWriters--
	l.writer = true
	l.mu.Unlock()
	return nil
}

func (l *rwSem) Unlock() {
	l.mu.Lock()
	l.writer = false
	l.changed.broadcastLocked()
	l.mu.Unlock()
}

// ctxMutex is a mutex whose acquisition honours a context.
type ctxMutex chan struct{}

func newCtxMutex() ctxMutex { return make(ctxMutex, 1) }

func (m ctxMutex) Lock(ctx context.Context) error {
	select {
	case m <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m ctxMutex) Unlock() { <-m }

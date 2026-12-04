package ubusio

import (
	"context"
	"sync"
)

// rwSem is a reader/writer lock whose acquisition honours a context, so
// that nothing waits for it without a bound. Waiting writers block new
// readers.
type rwSem struct {
	mu      sync.Mutex
	readers int
	writer  bool
	waiting int           // writers waiting
	changed chan struct{} // closed on every release
}

// waitCh returns the channel closed at the next release; l.mu held.
func (l *rwSem) waitCh() chan struct{} {
	if l.changed == nil {
		l.changed = make(chan struct{})
	}
	return l.changed
}

// wake wakes all waiters; l.mu held.
func (l *rwSem) wake() {
	if l.changed != nil {
		close(l.changed)
		l.changed = nil
	}
}

// tryRLock takes the lock if that needs no waiting.
func (l *rwSem) tryRLock() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.writer || l.waiting > 0 {
		return false
	}
	l.readers++
	return true
}

func (l *rwSem) RLock(ctx context.Context) error {
	for {
		l.mu.Lock()
		if !l.writer && l.waiting == 0 {
			l.readers++
			l.mu.Unlock()
			return nil
		}
		ch := l.waitCh()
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
		l.wake()
	}
	l.mu.Unlock()
}

func (l *rwSem) Lock(ctx context.Context) error {
	l.mu.Lock()
	l.waiting++
	for l.writer || l.readers > 0 {
		ch := l.waitCh()
		l.mu.Unlock()
		select {
		case <-ch:
			l.mu.Lock()
		case <-ctx.Done():
			l.mu.Lock()
			l.waiting--
			l.wake() // readers held back by this writer may go
			l.mu.Unlock()
			return ctx.Err()
		}
	}
	l.waiting--
	l.writer = true
	l.mu.Unlock()
	return nil
}

func (l *rwSem) Unlock() {
	l.mu.Lock()
	l.writer = false
	l.wake()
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

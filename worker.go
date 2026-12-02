package ubusio

import (
	"context"
	"sync"
	"sync/atomic"
)

// job is a unit of handler work. drop, if set, is called instead of run
// when the job is discarded without running (the pool stopped or the
// receiver closed), so that what the job holds (memory budget, a file
// descriptor) is released.
type job struct {
	run  func()
	drop func()
	// counted is the pool whose work counter this job is part of (user
	// handler work, which Conn.Shutdown waits for); nil for the pool's
	// own bookkeeping jobs.
	counted *workerPool
}

func (j job) discard() {
	if j.drop != nil {
		j.drop()
	}
	j.finish()
}

// finish ends the job's share of the work counter.
func (j job) finish() {
	if j.counted != nil {
		j.counted.work.done()
	}
}

// tracker counts outstanding work and lets Shutdown wait for it to reach
// zero.
type tracker struct {
	n       atomic.Int64
	waiting atomic.Bool
	mu      sync.Mutex
	waiters []chan struct{}
}

func (t *tracker) add() { t.n.Add(1) }

func (t *tracker) done() {
	if t.n.Add(-1) == 0 && t.waiting.Load() {
		t.mu.Lock()
		for _, w := range t.waiters {
			close(w)
		}
		t.waiters = nil
		t.waiting.Store(false)
		t.mu.Unlock()
	}
}

// wait returns nil when no work is outstanding, ctx.Err() when ctx ends
// first, and nil when stop is closed.
func (t *tracker) wait(ctx context.Context, stop <-chan struct{}) error {
	for {
		t.mu.Lock()
		if t.n.Load() == 0 {
			t.mu.Unlock()
			return nil
		}
		w := make(chan struct{})
		t.waiters = append(t.waiters, w)
		t.waiting.Store(true)
		t.mu.Unlock()
		// done() may have run between the check and the registration.
		if t.n.Load() == 0 {
			return nil
		}
		select {
		case <-w:
		case <-ctx.Done():
			return ctx.Err()
		case <-stop:
			return nil
		}
	}
}

// workerPool runs handler jobs on a fixed number of goroutines with a
// bounded queue. Jobs that must keep their relative order (deliveries to
// one listener or subscriber) go through an orderedQueue first.
type workerPool struct {
	jobs chan job
	wg   sync.WaitGroup

	mu      sync.Mutex // guards stopped, queues and sends to jobs
	stopped bool
	stopCh  chan struct{}
	queues  map[*orderedQueue]struct{} // open ordered queues

	// work counts user handler work: running, queued and deferred.
	work tracker
}

func newWorkerPool(workers, queue int) *workerPool {
	p := &workerPool{jobs: make(chan job, queue), stopCh: make(chan struct{})}
	p.wg.Add(workers)
	for i := 0; i < workers; i++ {
		go p.run()
	}
	return p
}

func (p *workerPool) run() {
	defer p.wg.Done()
	for {
		select {
		case j := <-p.jobs:
			// select picks randomly among ready cases: never start a
			// job once the pool is stopped.
			if p.isStopped() {
				j.discard()
				return
			}
			j.run()
			j.finish()
		case <-p.stopCh:
			return
		}
	}
}

// trySubmit queues a job without blocking. It reports false (and does
// not call drop) when the queue is full or the pool is stopped.
func (p *workerPool) trySubmit(run, drop func()) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped {
		return false
	}
	select {
	case p.jobs <- job{run: run, drop: drop}:
		return true
	default:
		return false
	}
}

// trySubmitWork is trySubmit for user handler work: the job is counted
// until it has run or been discarded.
func (p *workerPool) trySubmitWork(run, drop func()) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped {
		return false
	}
	p.work.add()
	select {
	case p.jobs <- job{run: run, drop: drop, counted: p}:
		return true
	default:
		p.work.done()
		return false
	}
}

// stop makes the workers exit once their current job returns. It does
// not wait for them, so it may be called from a job. Queued jobs are
// discarded (their drop functions run).
func (p *workerPool) stop() {
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return
	}
	p.stopped = true
	close(p.stopCh)
	var queued []job
	for {
		select {
		case j := <-p.jobs:
			queued = append(queued, j)
			continue
		default:
		}
		break
	}
	queues := p.queues
	p.queues = nil
	p.mu.Unlock()
	for _, j := range queued {
		j.discard()
	}
	// Receivers waiting behind a running job release their backlog now,
	// not when that job ends.
	for q := range queues {
		q.close()
	}
}

func (p *workerPool) isStopped() bool {
	select {
	case <-p.stopCh:
		return true
	default:
		return false
	}
}

// wait blocks until all workers have exited (tests only).
func (p *workerPool) wait() { p.wg.Wait() }

// orderedQueue serialises the jobs of one receiver (an event listener or
// a subscriber) on the shared pool: at most one of its jobs runs at a
// time, in submission order. Its backlog is bounded by limit.
//
// Closing the queue (the receiver was closed) discards the backlog; a job
// that was already taken from it may finish, and no other job starts
// after close returns.
type orderedQueue struct {
	pool  *workerPool
	limit int

	mu      sync.Mutex
	pending []job
	running bool
	closed  bool
}

func newOrderedQueue(pool *workerPool, limit int) *orderedQueue {
	q := &orderedQueue{pool: pool, limit: limit}
	pool.mu.Lock()
	if pool.stopped {
		q.closed = true
	} else {
		if pool.queues == nil {
			pool.queues = make(map[*orderedQueue]struct{})
		}
		pool.queues[q] = struct{}{}
	}
	pool.mu.Unlock()
	return q
}

// submit queues a job. It reports false (and does not call drop) when
// the receiver's backlog is full, the receiver is closed or the pool
// cannot take more work.
func (q *orderedQueue) submit(run, drop func()) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed || len(q.pending) >= q.limit {
		return false
	}
	q.pool.work.add()
	q.pending = append(q.pending, job{run: run, drop: drop, counted: q.pool})
	if q.running {
		return true
	}
	if !q.pool.trySubmit(q.drain, q.discardAll) {
		q.pending = q.pending[:len(q.pending)-1]
		q.pool.work.done()
		return false
	}
	q.running = true
	return true
}

// close discards the backlog and refuses further jobs.
func (q *orderedQueue) close() {
	q.mu.Lock()
	q.closed = true
	q.mu.Unlock()
	q.pool.mu.Lock()
	delete(q.pool.queues, q)
	q.pool.mu.Unlock()
	q.discardAll()
}

// discardAll drops every queued job.
func (q *orderedQueue) discardAll() {
	q.mu.Lock()
	pending := q.pending
	q.pending = nil
	q.mu.Unlock()
	for _, j := range pending {
		j.discard()
	}
}

func (q *orderedQueue) drain() {
	for {
		q.mu.Lock()
		if len(q.pending) == 0 {
			q.running = false
			q.mu.Unlock()
			return
		}
		if q.pool.isStopped() {
			// Discard the backlog of a stopped connection.
			pending := q.pending
			q.pending = nil
			q.running = false
			q.mu.Unlock()
			for _, j := range pending {
				j.discard()
			}
			return
		}
		j := q.pending[0]
		q.pending[0] = job{}
		q.pending = q.pending[1:]
		q.mu.Unlock()
		j.run()
		j.finish()
	}
}

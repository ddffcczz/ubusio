package ubusio

import "sync"

// job is a unit of handler work. drop, if set, is called instead of run
// when the job is discarded without running (the pool stopped or the
// receiver closed), so that what the job holds (memory budget, a file
// descriptor) is released.
type job struct {
	run  func()
	drop func()
}

func (j job) discard() {
	if j.drop != nil {
		j.drop()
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
	case p.jobs <- job{run, drop}:
		return true
	default:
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
	q.pending = append(q.pending, job{run, drop})
	if q.running {
		return true
	}
	if !q.pool.trySubmit(q.drain, q.discardAll) {
		q.pending = q.pending[:len(q.pending)-1]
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
	}
}

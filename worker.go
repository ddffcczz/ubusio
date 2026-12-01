package ubusio

import "sync"

// workerPool runs handler jobs on a fixed number of goroutines with a
// bounded queue. Jobs that must keep their relative order (deliveries to
// one listener or subscriber) go through an orderedQueue first.
type workerPool struct {
	jobs     chan func()
	stopOnce sync.Once
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

func newWorkerPool(workers, queue int) *workerPool {
	p := &workerPool{jobs: make(chan func(), queue), stopCh: make(chan struct{})}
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
		case job := <-p.jobs:
			// select picks randomly among ready cases: never start a
			// job once the pool is stopped.
			if p.stopped() {
				return
			}
			job()
		case <-p.stopCh:
			return
		}
	}
}

// trySubmit queues job without blocking. It reports false when the queue
// is full or the pool is stopped.
func (p *workerPool) trySubmit(job func()) bool {
	select {
	case <-p.stopCh:
		return false
	default:
	}
	select {
	case p.jobs <- job:
		return true
	default:
		return false
	}
}

// stop makes the workers exit once their current job returns. It does
// not wait for them, so it may be called from a job. Queued jobs are
// discarded.
func (p *workerPool) stop() {
	p.stopOnce.Do(func() { close(p.stopCh) })
}

func (p *workerPool) stopped() bool {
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
type orderedQueue struct {
	pool  *workerPool
	limit int

	mu      sync.Mutex
	pending []func()
	running bool
}

func newOrderedQueue(pool *workerPool, limit int) *orderedQueue {
	return &orderedQueue{pool: pool, limit: limit}
}

// submit queues job. It reports false (and drops the job) when the
// receiver's backlog is full or the pool cannot take more work.
func (q *orderedQueue) submit(job func()) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.pending) >= q.limit {
		return false
	}
	q.pending = append(q.pending, job)
	if q.running {
		return true
	}
	if !q.pool.trySubmit(q.drain) {
		q.pending = q.pending[:len(q.pending)-1]
		return false
	}
	q.running = true
	return true
}

func (q *orderedQueue) drain() {
	for {
		q.mu.Lock()
		if len(q.pending) == 0 {
			q.running = false
			q.mu.Unlock()
			return
		}
		if q.pool.stopped() {
			// Discard the backlog of a stopped connection.
			q.pending = nil
			q.running = false
			q.mu.Unlock()
			return
		}
		job := q.pending[0]
		q.pending[0] = nil
		q.pending = q.pending[1:]
		q.mu.Unlock()
		job()
	}
}

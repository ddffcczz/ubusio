package ubusio

import "sync"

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
	// from is set for work that must not start once its session ended.
	from *session
	// owner is set for a method call, which must not hold a queue slot
	// once its object is removed.
	owner *Object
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
// zero. Closing the gate refuses new handler work: the check and the
// count happen together, so no work slips in after the close.
type tracker struct {
	mu     sync.Mutex
	n      int
	closed bool          // gate
	zero   chan struct{} // closed when n reaches zero
}

// add counts work that is part of what is already running: requests in
// flight, deferred requests.
func (t *tracker) add() {
	t.mu.Lock()
	t.n++
	t.mu.Unlock()
}

// tryAdd counts new handler work unless the gate is closed.
func (t *tracker) tryAdd() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return false
	}
	t.n++
	return true
}

func (t *tracker) done() {
	t.mu.Lock()
	t.n--
	if t.n == 0 && t.zero != nil {
		close(t.zero)
		t.zero = nil
	}
	t.mu.Unlock()
}

func (t *tracker) closeGate() {
	t.mu.Lock()
	t.closed = true
	t.mu.Unlock()
}

// idle reports whether no work is outstanding.
func (t *tracker) idle() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.n == 0
}

// wait returns true when no work is outstanding, false if stop is closed
// first.
func (t *tracker) wait(stop <-chan struct{}) bool {
	for {
		t.mu.Lock()
		if t.n == 0 {
			t.mu.Unlock()
			return true
		}
		if t.zero == nil {
			t.zero = make(chan struct{})
		}
		zero := t.zero
		t.mu.Unlock()
		select {
		case <-zero:
		case <-stop:
			return false
		}
	}
}

// submitResult tells why work was not accepted.
type submitResult uint8

const (
	submitted     submitResult = iota
	submitFull                 // no room: overload
	submitRefused              // shutting down or receiver closed
)

// workerPool runs handler jobs on a fixed number of goroutines with a
// bounded queue. Jobs that must keep their relative order (deliveries to
// one listener or subscriber) go through an orderedQueue first.
type workerPool struct {
	jobs chan job
	wg   sync.WaitGroup

	mu      sync.Mutex // guards stopped, queues and sends to jobs
	stopped bool
	stopCh  chan struct{}
	queues  map[*orderedQueue]struct{} // ordered queues with a backlog

	// work counts what Shutdown waits for.
	work tracker
	// afterTake is a test hook.
	afterTake func()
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

// trySubmitWork is trySubmit for new user handler work: the job is
// counted until it has run or been discarded.
func (p *workerPool) trySubmitWork(from *session, owner *Object, run, drop func()) submitResult {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped || !p.work.tryAdd() {
		return submitRefused
	}
	select {
	case p.jobs <- job{run: run, drop: drop, counted: p, from: from, owner: owner}:
		return submitted
	default:
		p.work.done()
		return submitFull
	}
}

// prune discards the queued work of the ended session s, so that it does
// not hold queue slots, budget or descriptors until a worker is free. The
// order of the other jobs in the shared queue may change.
func (p *workerPool) prune(s *session) {
	queues := p.discardQueued(func(j job) bool { return j.from == s })
	for _, q := range queues {
		q.prune(s)
	}
}

// pruneOwner discards the method calls of the removed object o queued in
// the shared queue, so that they do not hold its slots until a worker is
// free.
func (p *workerPool) pruneOwner(o *Object) {
	p.discardQueued(func(j job) bool { return j.owner == o })
}

// discardQueued discards the jobs of the shared queue that isDiscarded
// selects and returns the ordered queues that have a backlog. The order of
// the other jobs may change.
func (p *workerPool) discardQueued(isDiscarded func(job) bool) (backlogged []*orderedQueue) {
	p.mu.Lock()
	var keep, dead []job
	for n := len(p.jobs); n > 0; n-- {
		select {
		case j := <-p.jobs:
			if isDiscarded(j) {
				dead = append(dead, j)
			} else {
				keep = append(keep, j)
			}
		default:
		}
	}
	for _, j := range keep {
		// There is room: only holders of p.mu send.
		p.jobs <- j
	}
	backlogged = make([]*orderedQueue, 0, len(p.queues))
	for q := range p.queues {
		backlogged = append(backlogged, q)
	}
	p.mu.Unlock()
	discardJobs(dead)
	return backlogged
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
	queues := make([]*orderedQueue, 0, len(p.queues))
	for q := range p.queues {
		queues = append(queues, q)
	}
	p.mu.Unlock()
	for _, j := range queued {
		j.discard()
	}
	// Receivers waiting behind a running job release their backlog now,
	// not when that job ends.
	for _, q := range queues {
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

// orderedQueue serialises the jobs of one receiver (an event listener or
// a subscriber) on the shared pool: at most one of its jobs runs at a
// time, in submission order. Its backlog is bounded by limit. The pool
// knows the queue exactly while it has a backlog, to release it when the
// pool stops.
//
// Closing the queue (the receiver was closed) discards the backlog. The
// closed check and the pick of the next job happen together, so no job is
// taken after close returns.
type orderedQueue struct {
	pool  *workerPool
	limit int

	mu      sync.Mutex
	pending []job
	running bool
	closed  bool
}

func newOrderedQueue(pool *workerPool, limit int) *orderedQueue {
	return &orderedQueue{pool: pool, limit: limit}
}

// track records that the queue has a backlog; false if the pool stopped.
// q.mu held.
func (q *orderedQueue) track() bool {
	p := q.pool
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped {
		return false
	}
	if p.queues == nil {
		p.queues = make(map[*orderedQueue]struct{})
	}
	p.queues[q] = struct{}{}
	return true
}

// untrack records that the backlog is empty; q.mu held.
func (q *orderedQueue) untrack() {
	q.pool.mu.Lock()
	delete(q.pool.queues, q)
	q.pool.mu.Unlock()
}

// submit queues a job of new handler work. Unless it returns submitted,
// drop is not called.
func (q *orderedQueue) submit(run, drop func()) submitResult {
	return q.submitFrom(nil, run, drop)
}

// submitFrom is submit for work that is discarded if session from ends
// before it starts.
func (q *orderedQueue) submitFrom(from *session, run, drop func()) submitResult {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return submitRefused
	}
	if len(q.pending) >= q.limit {
		return submitFull
	}
	if !q.pool.work.tryAdd() {
		return submitRefused
	}
	if !q.track() {
		q.pool.work.done()
		return submitRefused
	}
	q.pending = append(q.pending, job{run: run, drop: drop, counted: q.pool, from: from})
	if q.running {
		return submitted
	}
	if !q.pool.trySubmit(q.drain, q.discardAll) {
		q.pending = q.pending[:len(q.pending)-1]
		if len(q.pending) == 0 {
			q.untrack()
		}
		q.pool.work.done()
		return submitFull
	}
	q.running = true
	return submitted
}

// takeAllLocked empties the backlog; q.mu held.
func (q *orderedQueue) takeAllLocked() []job {
	pending := q.pending
	q.pending = nil
	q.untrack()
	return pending
}

func discardJobs(jobs []job) {
	for _, j := range jobs {
		j.discard()
	}
}

// prune discards the backlog that came from the ended session s.
func (q *orderedQueue) prune(s *session) {
	q.mu.Lock()
	var keep, dead []job
	for _, j := range q.pending {
		if j.from == s {
			dead = append(dead, j)
		} else {
			keep = append(keep, j)
		}
	}
	q.pending = keep
	if len(keep) == 0 && len(dead) > 0 {
		q.untrack()
	}
	q.mu.Unlock()
	discardJobs(dead)
}

// close discards the backlog and refuses further jobs.
func (q *orderedQueue) close() {
	q.mu.Lock()
	q.closed = true
	pending := q.takeAllLocked()
	q.mu.Unlock()
	discardJobs(pending)
}

// discardAll drops every queued job.
func (q *orderedQueue) discardAll() {
	q.mu.Lock()
	pending := q.takeAllLocked()
	q.running = false
	q.mu.Unlock()
	discardJobs(pending)
}

func (q *orderedQueue) drain() {
	for {
		q.mu.Lock()
		if q.closed || len(q.pending) == 0 || q.pool.isStopped() {
			pending := q.takeAllLocked()
			q.running = false
			q.mu.Unlock()
			discardJobs(pending)
			return
		}
		j := q.pending[0]
		q.pending[0] = job{}
		q.pending = q.pending[1:]
		if len(q.pending) == 0 {
			q.untrack()
		}
		q.mu.Unlock()
		if h := q.pool.afterTake; h != nil {
			h()
		}
		j.run()
		j.finish()
	}
}

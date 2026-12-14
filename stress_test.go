//go:build unix

package ubusio

import (
	"context"
	"errors"
	"math/rand"
	"os"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
	"github.com/ddffcczz/ubusio/internal/fakeubusd"
)

// stressDuration is how long TestLifecycleStress runs: UBUSIO_STRESS
// (a Go duration) or one second.
func stressDuration(t *testing.T) time.Duration {
	v := os.Getenv("UBUSIO_STRESS")
	if v == "" {
		return time.Second
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// TestLifecycleStress runs randomized rounds of Close, Shutdown, daemon
// restarts and late requests against each other. Every round must end:
// all calls return, results are from the documented set, no work, budget
// or goroutine is left. The seed is logged; UBUSIO_SEED repeats it.
func TestLifecycleStress(t *testing.T) {
	seed := time.Now().UnixNano()
	if v := os.Getenv("UBUSIO_SEED"); v != "" {
		seed, _ = strconv.ParseInt(v, 10, 64)
	}
	t.Logf("seed %d", seed)
	rng := rand.New(rand.NewSource(seed))
	end := time.Now().Add(stressDuration(t))
	rounds := 0
	for time.Now().Before(end) {
		rounds++
		stressRound(t, rng.Int63())
		if t.Failed() {
			t.Fatalf("round %d, seed %d", rounds, seed)
		}
	}
	expectNoLeakedGoroutines(t)
	t.Logf("%d rounds", rounds)
}

func stressRound(t *testing.T, seed int64) {
	rng := rand.New(rand.NewSource(seed))
	pause := func(max int) time.Duration { return time.Duration(rng.Intn(max)) * time.Millisecond }
	srv := startServer(t)
	path := srv.Path()
	defer func() { srv.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	opts := []Option{WithSocketPath(path), WithHandlerWorkers(1+rng.Intn(3), 1+rng.Intn(8)), WithRequestTimeout(2 * time.Second)}
	switch rng.Intn(3) {
	case 0:
		opts = append(opts, WithReconnect(func(int) time.Duration { return 2 * time.Millisecond }))
	case 1:
		opts = append(opts, WithLazyConnect(), WithReconnect(func(int) time.Duration { return 2 * time.Millisecond }))
	}
	c, err := Dial(ctx, opts...)
	if err != nil {
		t.Error(err)
		return
	}
	caller, err := Dial(ctx, WithSocketPath(path), WithRequestTimeout(500*time.Millisecond),
		WithReconnect(func(int) time.Duration { return 2 * time.Millisecond }))
	if err != nil {
		t.Error(err)
		return
	}
	handlerSleep := pause(10)
	obj, err := c.AddObject(ctx, "stress", []Method{{Name: "m", Handler: func(hctx context.Context, r *Request) error {
		select {
		case <-time.After(handlerSleep):
		case <-hctx.Done():
		}
		if r.CallerID%3 == 0 {
			c.Lookup(hctx, "stress")
		}
		return r.Reply(map[string]any{"ok": int32(1)})
	}}})
	if err != nil {
		t.Error(err)
		return
	}
	l, err := c.Listen(ctx, func(Event) {}, "stress.*")
	if err != nil {
		t.Error(err)
		return
	}
	m, err := c.Monitor(ctx, func(MonitorEvent) {})
	if err != nil {
		t.Error(err)
		return
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	run := func(fn func()) {
		wg.Add(1)
		go func() { defer wg.Done(); fn() }()
	}
	for i := 0; i < 3; i++ {
		run(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				// No deadline of our own: the request timeout bounds a
				// call that was in flight at the final close, which ubus
				// never answers.
				caller.Call(context.Background(), "stress", "m", nil)
				caller.Send(context.Background(), "stress.x", nil)
			}
		})
	}
	var restarted *fakeubusd.Server
	var rmu sync.Mutex
	doRestart := rng.Intn(2) == 0
	restartAfter := pause(20)
	if doRestart {
		run(func() {
			time.Sleep(restartAfter)
			rmu.Lock()
			defer rmu.Unlock()
			srv.Close()
			n, err := fakeubusd.Listen(path)
			if err != nil {
				t.Error(err)
				return
			}
			restarted = n
		})
	}
	actions := 1 + rng.Intn(5)
	for i := 0; i < actions; i++ {
		kind, delay, deadline := rng.Intn(5), pause(30), time.Millisecond+pause(100)
		run(func() {
			time.Sleep(delay)
			switch kind {
			case 0:
				c.Close()
			case 1, 2:
				sctx, cancel := context.WithTimeout(context.Background(), deadline)
				defer cancel()
				err := c.Shutdown(sctx)
				if err != nil && !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, ErrShutdownAborted) {
					t.Errorf("Shutdown: %v", err)
				}
			case 3:
				obj.Close()
				l.Close()
			case 4:
				m.Close()
				c.Monitor(context.Background(), func(MonitorEvent) {})
			}
		})
	}
	time.Sleep(40 * time.Millisecond)
	close(stop)
	done := make(chan struct{})
	go func() {
		defer close(done)
		wg.Wait()
		c.Close()
		caller.Close()
	}()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		buf := make([]byte, 1<<20)
		t.Errorf("round did not end:\n%s", buf[:runtime.Stack(buf, true)])
		return
	}
	rmu.Lock()
	if restarted != nil {
		srv = restarted
	}
	rmu.Unlock()
	// Handlers that ignored nothing end shortly after Close.
	deadline := time.Now().Add(5 * time.Second)
	for {
		c.worker.work.mu.Lock()
		n := c.worker.work.n
		c.worker.work.mu.Unlock()
		used := c.budget.used.Load()
		if n == 0 && used == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Errorf("left over: %d units of work, %d bytes of budget", n, used)
			break
		}
		time.Sleep(time.Millisecond)
	}
}

// TestStateTransitionsStress races admission, workers taking queued work,
// several Shutdown calls with random deadlines and Close against each
// other, with handlers that hang until the test releases them. UBUSIO_STRESS
// sets the duration, UBUSIO_SEED repeats a run.
func TestStateTransitionsStress(t *testing.T) {
	seed := time.Now().UnixNano()
	if v := os.Getenv("UBUSIO_SEED"); v != "" {
		seed, _ = strconv.ParseInt(v, 10, 64)
	}
	t.Logf("seed %d", seed)
	rng := rand.New(rand.NewSource(seed))
	var total transitionTotals
	for end := time.Now().Add(stressDuration(t)); time.Now().Before(end); {
		total.rounds++
		transitionRound(t, rng.Int63(), &total)
		if t.Failed() {
			t.Fatalf("round %d, seed %d", total.rounds, seed)
		}
	}
	t.Logf("%+v", total)
}

type transitionTotals struct {
	rounds, drained, forced, withHungHandlers, answered, lateBegins int
}

type lifeKey struct{}

func transitionRound(t *testing.T, seed int64, total *transitionTotals) {
	rng := rand.New(rand.NewSource(seed))
	micro := func(max int) time.Duration { return time.Duration(rng.Intn(max)) * time.Microsecond }
	srv := startServer(t)
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	workers := 1 + rng.Intn(4)
	hangOneIn := 0 // never: such rounds can drain
	if rng.Intn(2) == 0 {
		hangOneIn = 2 + rng.Intn(20)
	}
	release := make(chan struct{})
	var released sync.Once
	defer released.Do(func() { close(release) })

	var returned atomic.Bool // some Close or forced Shutdown returned
	var begins, lateBegins atomic.Int32
	enter := func() {
		if returned.Load() {
			lateBegins.Add(1)
		}
		if n := begins.Add(1); hangOneIn > 0 && int(n)%hangOneIn == 0 {
			transitionHang(release)
		}
	}
	type lifeResult struct{ found lifeState }
	opts := []Option{WithSocketPath(srv.Path()), WithHandlerWorkers(workers, 4+rng.Intn(60)),
		withHooks(testHooks{
			afterTake: func() {
				if begins.Load()%3 == 0 {
					runtime.Gosched()
				}
			},
			entered: func(ctx context.Context, found lifeState) {
				if r, ok := ctx.Value(lifeKey{}).(*lifeResult); ok {
					r.found = found
				}
			},
		})}
	c, err := Dial(ctx, opts...)
	if err != nil {
		t.Error(err)
		return
	}
	var ran sync.Map
	var completers sync.WaitGroup
	obj, err := c.AddObject(ctx, "tr", []Method{{Name: "m", Handler: func(_ context.Context, r *Request) error {
		id, _ := r.Args.Int("id")
		ran.Store(id, true)
		if id%2 == 0 {
			if f := r.TakeFD(); f != nil {
				f.Close()
			}
		}
		enter()
		if id%5 == 0 {
			r.Defer()
			completers.Add(1)
			go func() { defer completers.Done(); r.Complete(nil) }()
		}
		return nil
	}}})
	if err != nil {
		t.Error(err)
		return
	}
	if _, err := c.Listen(ctx, func(Event) { enter() }, "tr.*"); err != nil {
		t.Error(err)
		return
	}
	if rng.Intn(2) == 0 {
		if _, err := c.Monitor(ctx, func(MonitorEvent) { enter() }, MonitorTypes(MessageInvoke)); err != nil {
			t.Error(err)
			return
		}
	}

	caller, err := Dial(ctx, WithSocketPath(srv.Path()))
	if err != nil {
		t.Error(err)
		return
	}
	pr, pw, err := os.Pipe() // closed per round: a long run has many
	if err != nil {
		t.Error(err)
		return
	}
	defer pr.Close()
	defer pw.Close()
	all, abandon := context.WithCancel(ctx)
	defer abandon()
	stop := make(chan struct{})
	var load sync.WaitGroup
	var mu sync.Mutex
	results := map[int64]error{}
	var next atomic.Int32
	id := obj.ID()
	for i := 0; i < 6; i++ {
		load.Add(1)
		go func() {
			defer load.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				n := next.Add(1)
				args := blobmsg.Table{{Name: "id", Value: n}}
				var err error
				switch {
				case n%7 == 0:
					_ = caller.Send(all, "tr.x", nil)
					continue
				case n%3 == 0:
					_, _, err = caller.CallIDFD(all, id, "m", args, pw)
				default:
					_, err = caller.CallID(all, id, "m", args)
				}
				mu.Lock()
				results[int64(n)] = err
				mu.Unlock()
				if err != nil {
					time.Sleep(100 * time.Microsecond)
				}
			}
		}()
	}

	type shutdown struct {
		state lifeResult
		err   error
	}
	shutdowns := make([]*shutdown, 1+rng.Intn(3))
	var forceWG sync.WaitGroup
	for i := range shutdowns {
		s := &shutdown{}
		shutdowns[i] = s
		delay, deadline := micro(5000), micro(30000)
		if hangOneIn == 0 && rng.Intn(2) == 0 {
			deadline = 10 * time.Second // lets the drain finish
		}
		forceWG.Add(1)
		go func() {
			defer forceWG.Done()
			time.Sleep(delay)
			sctx, cancel := context.WithTimeout(context.WithValue(context.Background(), lifeKey{}, &s.state), deadline)
			defer cancel()
			s.err = c.Shutdown(sctx)
			if s.err != nil {
				returned.Store(true)
			}
		}()
	}
	closes := rng.Intn(3)
	if hangOneIn == 0 && rng.Intn(2) == 0 {
		closes = 0
	}
	for i := 0; i < closes; i++ {
		delay := micro(20000)
		forceWG.Add(1)
		go func() {
			defer forceWG.Done()
			time.Sleep(delay)
			c.Close()
			returned.Store(true)
		}()
	}
	// Neither Close nor a Shutdown past its deadline waits for handlers,
	// which may all be hanging here.
	wait := func(wg *sync.WaitGroup, what string) bool {
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
			return true
		case <-time.After(15 * time.Second):
			buf := make([]byte, 1<<20)
			t.Errorf("%s did not end:\n%s", what, buf[:runtime.Stack(buf, true)])
			return false
		}
	}
	if !wait(&forceWG, "Shutdown and Close") {
		return
	}
	c.mu.Lock()
	life, graceful := c.life, c.graceful
	c.mu.Unlock()
	if life != lifeClosed {
		t.Error("not closed")
		return
	}
	returned.Store(true)
	close(stop)
	time.Sleep(100 * time.Millisecond)
	abandon()
	if !wait(&load, "callers") {
		return
	}
	caller.Close()

	// One outcome for every Shutdown that found the connection not closed.
	for _, s := range shutdowns {
		switch {
		case graceful || s.state.found == lifeClosed:
			if s.err != nil {
				t.Errorf("graceful %v, found %d: Shutdown: %v", graceful, s.state.found, s.err)
			}
		case !errors.Is(s.err, context.DeadlineExceeded) && !errors.Is(s.err, ErrShutdownAborted):
			t.Errorf("forced close, found %d: Shutdown: %v", s.state.found, s.err)
		}
	}
	if graceful {
		total.drained++
		for n, err := range results {
			if _, did := ran.Load(n); did {
				if err != nil {
					t.Errorf("drained, but call %d ran and was not answered: %v", n, err)
				}
				total.answered++
			}
		}
	} else {
		total.forced++
	}

	// The library's own goroutines are gone although handlers hang.
	var hung, own []string
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		hung, own = goroutines()
		if len(own) == 0 || time.Now().After(end) {
			break
		}
	}
	if len(own) != 0 {
		t.Errorf("%d library goroutines left (%d in handlers), first:\n%s", len(own), len(hung), own[0])
		return
	}
	if len(hung) > 0 {
		total.withHungHandlers++
		if graceful {
			t.Error("drained with a handler still running")
		}
		if len(hung) > workers {
			t.Errorf("%d hung handlers on %d workers", len(hung), workers)
		}
	}
	// At most a start already decided per worker follows the close.
	if n := int(lateBegins.Load()); n > workers {
		t.Errorf("%d handlers began after the close, %d workers", n, workers)
	}
	total.lateBegins += int(lateBegins.Load())

	released.Do(func() { close(release) })
	// Handlers start the completers: wait for the workers to be gone first,
	// then no Add can race with the Wait.
	expectNoLeakedGoroutines(t)
	completers.Wait()
	for end := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		c.worker.work.mu.Lock()
		n := c.worker.work.n
		c.worker.work.mu.Unlock()
		c.fds.mu.Lock()
		files := len(c.fds.files)
		c.fds.mu.Unlock()
		used := c.Stats().BufferedBytes
		if n == 0 && files == 0 && used == 0 {
			return
		}
		if time.Now().After(end) {
			t.Errorf("work %d, descriptors %d, buffered bytes %d", n, files, used)
			return
		}
	}
}

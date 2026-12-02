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
	"testing"
	"time"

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

//go:build compat

package ubusio_test

import (
	"context"
	"errors"
	"math/rand"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ddffcczz/ubusio"
)

// TestCompatLifecycleStress runs rounds of calls with and without
// descriptors, events and a monitor against the real ubusd, restarts the
// daemon under them and ends with Shutdown or Close. Every call must
// return, a restart must restore the object, the listener and the monitor,
// and no descriptor, goroutine, buffered message or object may be left.
//
// UBUSIO_STRESS sets the duration (default: 3 rounds), UBUSIO_SEED
// repeats a run.
func TestCompatLifecycleStress(t *testing.T) {
	b := newBench(t, "")
	if b.ubusd == nil {
		t.Skip("needs a private ubusd started by the test (UBUSIO_UBUSD)")
	}
	if os.Getuid() != 0 {
		t.Skip("the monitor needs root")
	}
	// The peer does not survive restarts of ubusd and is not needed.
	if b.peer != nil {
		b.peer.Process.Kill()
		b.peer.Wait()
		b.peer = nil
	}
	seed := time.Now().UnixNano()
	if v := os.Getenv("UBUSIO_SEED"); v != "" {
		seed, _ = strconv.ParseInt(v, 10, 64)
	}
	var duration time.Duration
	if v := os.Getenv("UBUSIO_STRESS"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			t.Fatal(err)
		}
		duration = d
	}
	t.Logf("seed %d", seed)
	rng := rand.New(rand.NewSource(seed))

	// One round first, so that what the process opens once is open.
	var total soakTotals
	soakRound(t, b, rng, true, &total)
	fds, goroutines := countFDs(t), runtime.NumGoroutine()

	end := time.Now().Add(duration)
	rounds := 1
	for !t.Failed() && (rounds < 3 || time.Now().Before(end)) {
		soakRound(t, b, rng, rounds%2 == 0, &total)
		rounds++
		eventually(t, func() bool { return countFDs(t) <= fds && runtime.NumGoroutine() <= goroutines })
	}
	t.Logf("%d rounds, %d restarts of ubusd, %d calls answered (%d with a descriptor), %d failed; descriptors %d, goroutines %d at the end (%d, %d after the first round)",
		rounds, total.restarts, total.ok.Load(), total.fds.Load(), total.failed.Load(), countFDs(t), runtime.NumGoroutine(), fds, goroutines)
	if t.Failed() {
		t.Logf("failed in round %d, seed %d", rounds, seed)
	}
}

type soakTotals struct {
	restarts        int
	ok, fds, failed atomic.Int64
}

func countFDs(t *testing.T) int {
	t.Helper()
	d, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Skip("needs /proc/self/fd")
	}
	return len(d)
}

// soakAllowed reports whether a call may fail with err while ubusd is
// restarted and connections are closed under it.
func soakAllowed(err error) bool {
	for _, want := range []error{ubusio.ErrConnectionLost, ubusio.ErrClosed, ubusio.ErrShuttingDown,
		context.DeadlineExceeded, ubusio.StatusNotFound} {
		if errors.Is(err, want) {
			return true
		}
	}
	return false
}

func soakRound(t *testing.T, b *bench, rng *rand.Rand, restart bool, total *soakTotals) {
	t.Helper()
	cx := ctx(t)
	opts := []ubusio.Option{
		ubusio.WithReconnect(ubusio.ExponentialBackoff(5*time.Millisecond, 50*time.Millisecond)),
		ubusio.WithRequestTimeout(2 * time.Second),
	}
	srv, cl, watch := b.dial(opts...), b.dial(opts...), b.dial(opts...)
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer pr.Close()
	defer pw.Close()
	delay := time.Duration(rng.Intn(3)) * time.Millisecond
	if _, err := srv.AddObject(cx, "compat.soak", []ubusio.Method{{Name: "m", Handler: func(hctx context.Context, r *ubusio.Request) error {
		if f := r.TakeFD(); f != nil {
			f.Close()
			if err := r.SetReplyFD(pr); err != nil {
				return err
			}
		}
		select {
		case <-time.After(delay):
		case <-hctx.Done():
		}
		return r.Reply(map[string]any{"ok": 1})
	}}}); err != nil {
		t.Fatal(err)
	}
	var events, reports atomic.Int64
	if _, err := srv.Listen(cx, func(ubusio.Event) { events.Add(1) }, "compat.soak.*"); err != nil {
		t.Fatal(err)
	}
	if _, err := watch.Monitor(cx, func(ubusio.MonitorEvent) { reports.Add(1) }); err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				var err error
				switch w {
				case 0, 1:
					_, err = cl.Call(context.Background(), "compat.soak", "m", nil)
				case 2:
					var f *os.File
					_, f, err = cl.CallFD(context.Background(), "compat.soak", "m", nil, pw)
					if f != nil {
						total.fds.Add(1)
						f.Close()
					} else if err == nil {
						t.Error("reply without the descriptor")
					}
				case 3:
					err = cl.Send(context.Background(), "compat.soak.tick", nil)
					time.Sleep(time.Millisecond)
				}
				switch {
				case err == nil:
					total.ok.Add(1)
				case soakAllowed(err):
					total.failed.Add(1)
					time.Sleep(time.Millisecond)
				default:
					t.Errorf("worker %d: %v", w, err)
					return
				}
			}
		}()
	}
	pause := func() { time.Sleep(time.Duration(20+rng.Intn(80)) * time.Millisecond) }
	pause()
	if restart {
		total.restarts++
		b.killUbusd()
		time.Sleep(time.Duration(rng.Intn(30)) * time.Millisecond)
		b.startUbusd()
		e, m := events.Load(), reports.Load()
		// Restored: the object answers, the listener and the monitor
		// receive again.
		eventually(t, func() bool {
			_, err := cl.Call(cx, "compat.soak", "m", nil)
			cl.Send(cx, "compat.soak.after", nil)
			return err == nil && events.Load() > e && reports.Load() > m
		})
		pause()
	}
	// End under load.
	if rng.Intn(3) == 0 {
		srv.Close()
	} else {
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(sctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	}
	close(stop)
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		buf := make([]byte, 1<<20)
		t.Fatalf("calls did not return:\n%s", buf[:runtime.Stack(buf, true)])
	}
	eventually(t, func() bool {
		out, err := b.cli("list")
		return err == nil && !strings.Contains(out, "compat.soak")
	})
	cl.Close()
	watch.Close()
	for i, c := range []*ubusio.Conn{srv, cl, watch} {
		eventually(t, func() bool { return c.Stats().BufferedBytes == 0 })
		if n := c.Stats().FDsLost; n != 0 {
			t.Errorf("connection %d lost %d descriptors", i, n)
		}
	}
}

//go:build linux

// Command benchgo is the Go half of the ubusio vs libubus benchmark
// (compat/bench.sh). It runs a fixed set of scenarios against a running
// ubusd and the C test peer (compat/peer.c, object "compat.c") and
// prints one tab separated line per measurement:
//
//	scenario <TAB> variant <TAB> metric <TAB> value
//
// compat/benchc.c runs the same scenarios with libubus and prints the
// same format, so that the two outputs can be put side by side.
//
// Usage: benchgo <socket> [scenario...]   (default: all)
package main

import (
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/ddffcczz/ubusio"
	"github.com/ddffcczz/ubusio/blobmsg"
)

var (
	sock string
	out  = bufio.NewWriter(os.Stdout)
)

func emit(scenario, variant, metric string, v float64) {
	fmt.Fprintf(out, "%s\t%s\t%s\t%.2f\n", scenario, variant, metric, v)
	out.Flush()
}

func must(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "benchgo:", err)
		os.Exit(1)
	}
}

func dial() *ubusio.Conn {
	c, err := ubusio.Dial(context.Background(), ubusio.WithSocketPath(sock))
	must(err)
	return c
}

func us(d time.Duration) float64 { return float64(d) / float64(time.Microsecond) }

// latency emits mean, p50 and p99 of the samples in microseconds.
func latency(scenario, variant string, s []time.Duration) {
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	var sum time.Duration
	for _, d := range s {
		sum += d
	}
	emit(scenario, variant, "mean_us", us(sum/time.Duration(len(s))))
	emit(scenario, variant, "p50_us", us(s[len(s)/2]))
	emit(scenario, variant, "p99_us", us(s[len(s)*99/100]))
}

// resources emits what the process holds after a scenario.
func resources(scenario string) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	emit(scenario, "-", "go_heap_inuse_kb", float64(ms.HeapInuse)/1024)
	emit(scenario, "-", "goroutines", float64(runtime.NumGoroutine()))
	if b, err := os.ReadFile("/proc/self/status"); err == nil {
		for _, l := range strings.Split(string(b), "\n") {
			if f := strings.Fields(l); len(f) >= 2 && (f[0] == "VmRSS:" || f[0] == "Threads:") {
				v, _ := strconv.ParseFloat(f[1], 64)
				name := "rss_kb"
				if f[0] == "Threads:" {
					name = "threads"
				}
				emit(scenario, "-", name, v)
			}
		}
	}
}

// cpuTime is the user and system time this process has used so far.
func cpuTime() time.Duration {
	var u syscall.Rusage
	must(syscall.Getrusage(syscall.RUSAGE_SELF, &u))
	return time.Duration(u.Utime.Nano() + u.Stime.Nano())
}

// emitMem emits the memory of this process. Resident (Rss) and
// proportional (Pss) set size are summed from the page tables; a kernel
// without /proc/<pid>/smaps_rollup (CONFIG_PROC_PAGE_MONITOR) only gives
// the approximate VmRSS, reported under its own name.
func emitMem(scenario, variant string) {
	b, err := os.ReadFile("/proc/self/smaps_rollup")
	if os.IsNotExist(err) {
		emit(scenario, variant, "client_vmrss_kb_sum", statusKB("VmRSS:"))
		return
	}
	must(err)
	emit(scenario, variant, "client_rss_kb_sum", field(b, "Rss:"))
	emit(scenario, variant, "client_pss_kb_sum", field(b, "Pss:"))
}

func statusKB(name string) float64 {
	b, err := os.ReadFile("/proc/self/status")
	must(err)
	return field(b, name)
}

// field returns the number following name at the start of a line of b.
func field(b []byte, name string) float64 {
	for _, l := range strings.Split(string(b), "\n") {
		if f := strings.Fields(l); len(f) >= 2 && f[0] == name {
			v, err := strconv.ParseFloat(f[1], 64)
			must(err)
			return v
		}
	}
	must(fmt.Errorf("no %s in /proc/self", name))
	return 0
}

// idle measures a connected client that has made one call and then waits.
func idle() {
	c := dial()
	defer c.Close()
	_, err := c.Call(context.Background(), "compat.c", "echo", payload(1))
	must(err)
	time.Sleep(2 * time.Second)
	emitMem("idle", "-")
	resources("idle")
}

// once is what one run of a short lived client does.
func once() {
	c := dial()
	defer c.Close()
	_, err := c.Call(context.Background(), "compat.c", "echo", payload(1))
	must(err)
}

// coldExec times whole processes: start, connect, lookup, call, exit.
func coldExec() {
	self, err := os.Executable()
	must(err)
	s := make([]time.Duration, 300)
	for i := range s {
		t := time.Now()
		cmd := exec.Command(self, sock, "once")
		cmd.Stderr = os.Stderr
		must(cmd.Run())
		s[i] = time.Since(t)
	}
	latency("cold_exec", "process", s)
}

func payload(n int) map[string]any { return map[string]any{"s": strings.Repeat("x", n)} }

func callSeq() {
	c := dial()
	defer c.Close()
	ctx := context.Background()
	for _, p := range []struct {
		name string
		size int
		n    int
	}{{"small", 1, 3000}, {"1KiB", 1024, 3000}, {"64KiB", 64 << 10, 500}} {
		args := payload(p.size)
		for i := 0; i < 100; i++ { // warm-up
			_, err := c.Call(ctx, "compat.c", "echo", args)
			must(err)
		}
		s := make([]time.Duration, p.n)
		for i := range s {
			t := time.Now()
			_, err := c.Call(ctx, "compat.c", "echo", args)
			must(err)
			s[i] = time.Since(t)
		}
		latency("call_seq", p.name, s)
	}
	resources("call_seq")
}

func callConc() {
	const dur = 2 * time.Second
	for _, n := range []int{1, 8, 64} {
		var total atomic.Int64
		var wg sync.WaitGroup
		conns := make([]*ubusio.Conn, n)
		for i := range conns {
			conns[i] = dial()
		}
		args := payload(1)
		cpu := cpuTime()
		start := time.Now()
		for _, c := range conns {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for time.Since(start) < dur {
					_, err := c.Call(context.Background(), "compat.c", "echo", args)
					must(err)
					total.Add(1)
				}
			}()
		}
		wg.Wait()
		took := time.Since(start)
		used := cpuTime() - cpu
		v := strconv.Itoa(n)
		emit("call_conc", v, "calls_per_s", float64(total.Load())/took.Seconds())
		emit("call_conc", v, "client_cpu_us_per_call", us(used)/float64(total.Load()))
		emit("call_conc", v, "client_cpu_cores", used.Seconds()/took.Seconds())
		emitMem("call_conc", v)
		if n == 64 {
			resources("call_conc")
		}
		for _, c := range conns {
			c.Close()
		}
	}
}

func events() {
	const n = 5000
	ctx := context.Background()
	// A handler queue as large as the burst: the C client has no queue,
	// so drops would make the two numbers incomparable.
	c, err := ubusio.Dial(ctx, ubusio.WithSocketPath(sock), ubusio.WithHandlerWorkers(4, 2*n))
	must(err)
	defer c.Close()
	// Send rate: the daemon fans out to the peer, which listens for
	// compat.ev.*.
	start := time.Now()
	for i := 0; i < n; i++ {
		must(c.Send(ctx, "compat.ev.bench", map[string]any{"i": int32(i)}))
	}
	emit("events", "send", "events_per_s", n/time.Since(start).Seconds())

	// Receive rate: the peer emits n events in a burst.
	var got atomic.Int64
	done := make(chan struct{})
	_, err = c.Listen(ctx, func(ubusio.Event) {
		if got.Add(1) == n {
			close(done)
		}
	}, "bench.burst")
	must(err)
	start = time.Now()
	_, err = c.Call(ctx, "compat.c", "burst", map[string]any{"type": "bench.burst", "n": int32(n)})
	must(err)
	select {
	case <-done:
		emit("events", "receive", "events_per_s", n/time.Since(start).Seconds())
	case <-time.After(10 * time.Second):
		emit("events", "receive", "received_of_5000", float64(got.Load()))
	}
	emit("events", "receive", "dropped_locally", float64(c.Stats().DroppedEvents))
	resources("events")
}

func objects() {
	ctx := context.Background()
	server, caller := dial(), dial()
	defer server.Close()
	defer caller.Close()
	t := time.Now()
	_, err := server.AddObject(ctx, "bench.obj", []ubusio.Method{{Name: "ping",
		Handler: func(ctx context.Context, r *ubusio.Request) error {
			return r.Reply(blobmsg.Table{{Name: "ok", Value: int32(1)}})
		}}})
	must(err)
	emit("object", "register", "us", us(time.Since(t)))
	for i := 0; i < 100; i++ {
		_, err := caller.Call(ctx, "bench.obj", "ping", nil)
		must(err)
	}
	s := make([]time.Duration, 3000)
	for i := range s {
		t := time.Now()
		_, err := caller.Call(ctx, "bench.obj", "ping", nil)
		must(err)
		s[i] = time.Since(t)
	}
	latency("object", "invoke", s)
	resources("object")
}

func lookupList() {
	ctx := context.Background()
	reg := dial()
	defer reg.Close()
	const n = 1000
	for i := 0; i < n; i++ {
		_, err := reg.AddObject(ctx, fmt.Sprintf("bench.list.%04d", i), nil)
		must(err)
	}
	c, err := ubusio.Dial(ctx, ubusio.WithSocketPath(sock), ubusio.WithReplyLimits(100000, 64<<20))
	must(err)
	defer c.Close()
	var s []time.Duration
	for i := 0; i < 30; i++ {
		t := time.Now()
		objs, err := c.Objects(ctx, "bench.list.*")
		must(err)
		if len(objs) != n {
			must(fmt.Errorf("listed %d objects, want %d", len(objs), n))
		}
		s = append(s, time.Since(t))
	}
	latency("lookup_list", "1000_objects", s)
	resources("lookup_list")
}

func cold() {
	ctx := context.Background()
	s := make([]time.Duration, 300)
	for i := range s {
		t := time.Now()
		c, err := ubusio.Dial(ctx, ubusio.WithSocketPath(sock))
		must(err)
		_, err = c.Call(ctx, "compat.c", "echo", payload(1))
		must(err)
		c.Close()
		s[i] = time.Since(t)
	}
	latency("cold_start", "connect+lookup+call", s)
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: benchgo <socket> [scenario...]")
		os.Exit(2)
	}
	sock = os.Args[1]
	if len(os.Args) == 3 && os.Args[2] == "once" {
		once()
		return
	}
	all := []struct {
		name string
		fn   func()
	}{{"idle", idle}, {"call_seq", callSeq}, {"call_conc", callConc}, {"events", events},
		{"object", objects}, {"lookup_list", lookupList}, {"cold_start", cold}, {"cold_exec", coldExec}}
	want := map[string]bool{}
	for _, a := range os.Args[2:] {
		want[a] = true
	}
	for _, s := range all {
		if len(want) == 0 || want[s.name] {
			s.fn()
		}
	}
}

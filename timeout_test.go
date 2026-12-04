//go:build unix

package ubusio

import (
	"context"
	"errors"
	"testing"
	"time"
)

type publicOp struct {
	name string
	run  func(ctx context.Context) error
}

// registrationOps are the public operations that create something on c.
func registrationOps(c *Conn) []publicOp {
	return []publicOp{
		{"AddObject", func(ctx context.Context) error { _, err := c.AddObject(ctx, "new", nil); return err }},
		{"Listen", func(ctx context.Context) error { _, err := c.Listen(ctx, func(Event) {}, "x"); return err }},
		{"Monitor", func(ctx context.Context) error { _, err := c.Monitor(ctx, func(MonitorEvent) {}); return err }},
		{"NewSubscriber", func(ctx context.Context) error { _, err := c.NewSubscriber(ctx, noopHandler); return err }},
		{"Conn.Subscribe", func(ctx context.Context) error { _, err := c.Subscribe(ctx, "src", noopHandler); return err }},
	}
}

// usedOps adds the operations on an object and a subscriber that exist
// already.
func usedOps(t *testing.T, c *Conn) []publicOp {
	t.Helper()
	obj, err := c.AddObject(ctxT(t), "own", nil)
	if err != nil {
		t.Fatal(err)
	}
	s, err := c.NewSubscriber(ctxT(t), noopHandler)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Watch(ctxT(t), "absent"); err != nil {
		t.Fatal(err)
	}
	return append(registrationOps(c),
		publicOp{"Notify", func(ctx context.Context) error { return obj.Notify(ctx, "n", nil) }},
		publicOp{"NotifyWait", func(ctx context.Context) error { _, err := obj.NotifyWait(ctx, "n", nil); return err }},
		publicOp{"Watch", func(ctx context.Context) error { return s.Watch(ctx, "other") }},
		publicOp{"Subscriber.Subscribe", func(ctx context.Context) error { return s.Subscribe(ctx, "src") }},
		publicOp{"SubscribeID", func(ctx context.Context) error { return s.SubscribeID(ctx, 12345) }},
	)
}

func lostLink(t *testing.T, opts ...Option) (*Conn, []publicOp, func()) {
	t.Helper()
	srv := startServer(t)
	c := dialT(t, srv, append(opts, quickBackoff())...)
	ops := usedOps(t, c)
	srv.SetRefuse(true)
	srv.DropClients()
	waitFor(t, func() bool { return c.ID() == 0 })
	return c, ops, func() { srv.SetRefuse(false) }
}

// The default request timeout bounds the wait for a new connection in
// every operation.
func TestDefaultTimeoutWaitingForReconnect(t *testing.T) {
	_, ops, _ := lostLink(t, WithRequestTimeout(testTimeout))
	for _, op := range ops {
		t.Run(op.name, func(t *testing.T) {
			wantDefaultTimeout(t, func() error { return op.run(context.Background()) })
		})
	}
}

func TestDefaultTimeoutWaitingForLazyConnect(t *testing.T) {
	c, err := Dial(ctxT(t), WithSocketPath(silentServer(t)), WithLazyConnect(), WithRequestTimeout(testTimeout))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, op := range registrationOps(c) {
		t.Run(op.name, func(t *testing.T) {
			wantDefaultTimeout(t, func() error { return op.run(context.Background()) })
		})
	}
}

// A caller's own deadline replaces the default timeout also while there is
// no connection.
func TestOwnDeadlineWaitingForReconnect(t *testing.T) {
	_, ops, _ := lostLink(t, WithRequestTimeout(50*time.Millisecond))
	for _, op := range ops {
		t.Run(op.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			start := time.Now()
			err := op.run(ctx)
			if d := time.Since(start); !errors.Is(err, context.DeadlineExceeded) || d < 200*time.Millisecond {
				t.Fatalf("got %v after %v", err, d)
			}
		})
	}
}

// With the default timeout disabled the operations wait for the
// connection.
func TestNoTimeoutWaitingForReconnect(t *testing.T) {
	_, ops, restore := lostLink(t, WithRequestTimeout(0))
	res := make([]<-chan error, len(ops))
	for i, op := range ops {
		res[i] = start(func() error { return op.run(context.Background()) })
	}
	time.Sleep(testTimeout)
	for i, op := range ops {
		pending(t, res[i], op.name)
	}
	restore()
	for i, op := range ops {
		// What they answer depends on the order they run in.
		recvErr(t, res[i], op.name)
	}
}

// The default request timeout bounds the wait for the registration lock,
// which a restore holds.
func TestDefaultTimeoutWaitingForRestore(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv, WithRequestTimeout(testTimeout))
	ops := usedOps(t, c)
	if err := c.regSem.Lock(ctxT(t)); err != nil {
		t.Fatal(err)
	}
	defer c.regSem.Unlock()
	for _, op := range ops {
		t.Run(op.name, func(t *testing.T) {
			wantDefaultTimeout(t, func() error { return op.run(context.Background()) })
		})
	}
}

// The stages of an operation share one default timeout.
func TestDefaultTimeoutNotResetBetweenStages(t *testing.T) {
	const total = time.Second
	for _, name := range []string{"AddObject", "Listen", "NewSubscriber", "Conn.Subscribe", "NotifyWait", "Subscriber.Subscribe", "SubscribeID"} {
		t.Run(name, func(t *testing.T) {
			srv := startServer(t)
			c := dialT(t, srv, WithRequestTimeout(total))
			var run func(context.Context) error
			for _, op := range usedOps(t, c) {
				if op.name == name {
					run = op.run
				}
			}
			// ubusd answers nothing more, and the first stage takes
			// most of the time.
			stall(t, srv, c)
			if err := c.regSem.Lock(ctxT(t)); err != nil {
				t.Fatal(err)
			}
			begin := time.Now()
			res := start(func() error { return run(context.Background()) })
			time.Sleep(total * 7 / 10)
			c.regSem.Unlock()
			err := recvErr(t, res, name)
			if d := time.Since(begin); !errors.Is(err, context.DeadlineExceeded) || d < total || d > total*3/2 {
				t.Fatalf("got %v after %v", err, d)
			}
		})
	}
}

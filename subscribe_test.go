package ubusio

import (
	"context"
	"encoding/binary"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
	"github.com/ddffcczz/ubusio/internal/fakeubusd"
)

// subFixture is a published object and a subscriber on another
// connection.
type subFixture struct {
	net   *pipeNet
	srv   *fakeubusd.Server
	c     *Conn
	obj   *Object
	s     *Subscriber
	notes atomic.Int32
}

// subscribeBoth are the two ways to subscribe.
var subscribeBoth = []struct {
	name        string
	subscribe   func(ctx context.Context, f *subFixture) error
	unsubscribe func(ctx context.Context, f *subFixture) error
}{
	{"path",
		func(ctx context.Context, f *subFixture) error { return f.s.Subscribe(ctx, "src") },
		func(ctx context.Context, f *subFixture) error { return f.s.Unsubscribe(ctx, "src") }},
	{"id",
		func(ctx context.Context, f *subFixture) error { return f.s.SubscribeID(ctx, f.obj.ID()) },
		func(ctx context.Context, f *subFixture) error { return f.s.UnsubscribeID(ctx, f.obj.ID()) }},
}

func newSubFixture(t *testing.T, opts ...Option) (*subFixture, func(method string) (<-chan struct{}, func())) {
	t.Helper()
	n := newPipeNet(t)
	pub := dialPipeT(t, n)
	obj, err := pub.AddObject(ctxT(t), "src", nil)
	if err != nil {
		t.Fatal(err)
	}
	srv := n.server()
	f := &subFixture{net: n, srv: srv, c: dialPipeT(t, n, opts...), obj: obj}
	f.s, err = f.c.NewSubscriber(ctxT(t), func(context.Context, *Request) error { f.notes.Add(1); return nil })
	if err != nil {
		t.Fatal(err)
	}
	// The connection's watcher is in place from here on.
	if err := f.s.Watch(ctxT(t), "absent"); err != nil {
		t.Fatal(err)
	}
	return f, srv.Hold
}

// delivered expects exactly one delivery of one notification.
func (f *subFixture) delivered(t *testing.T) {
	t.Helper()
	before := f.notes.Load()
	if _, err := f.obj.NotifyWait(ctxT(t), "n", nil); err != nil {
		t.Fatal(err)
	}
	if n := f.notes.Load() - before; n != 1 {
		t.Fatalf("notification delivered %d times", n)
	}
}

func (f *subFixture) subscribers(t *testing.T, want int) {
	t.Helper()
	requireSettled(t, func() bool { return f.srv.Subscribers("src") == want }, "ubusd has an unexpected number of subscribers of src")
}

// A subscription whose caller gave up after the request was sent is
// removed again, and a later call makes a new one.
func TestAbandonedSubscribeIsUndone(t *testing.T) {
	for _, k := range subscribeBoth {
		t.Run(k.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, hold := newSubFixture(t)
				seen, release := hold("subscribe")
				ctx, cancel := context.WithCancel(context.Background())
				res := start(func() error { return k.subscribe(ctx, f) })
				await(t, seen, "subscribe")
				cancel()
				// Without waiting for ubusd.
				if err := recvErr(t, res, "subscribe"); !errors.Is(err, context.Canceled) {
					t.Fatalf("got %v", err)
				}
				if err := k.unsubscribe(ctxT(t), f); !errors.Is(err, StatusNotFound) {
					t.Fatalf("unsubscribe: %v", err)
				}
				release()
				f.subscribers(t, 0)
				if err := k.subscribe(ctxT(t), f); err != nil {
					t.Fatal(err)
				}
				f.subscribers(t, 1)
				f.delivered(t)
			})
		})
	}
}

// The caller does not wait for the removal either.
func TestAbandonedSubscribeDoesNotWaitForRemoval(t *testing.T) {
	for _, k := range subscribeBoth {
		t.Run(k.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, hold := newSubFixture(t)
				seen, release := hold("subscribe")
				removal, releaseRemoval := hold("unsubscribe")
				ctx, cancel := context.WithCancel(context.Background())
				res := start(func() error { return k.subscribe(ctx, f) })
				await(t, seen, "subscribe")
				cancel()
				if err := recvErr(t, res, "subscribe"); !errors.Is(err, context.Canceled) {
					t.Fatalf("got %v", err)
				}
				release()
				await(t, removal, "unsubscribe")
				// A new subscription is not sent before the removal is over.
				next := start(func() error { return k.subscribe(ctxT(t), f) })
				pending(t, next, "subscribe during the removal")
				releaseRemoval()
				if err := recvErr(t, next, "subscribe"); err != nil {
					t.Fatal(err)
				}
				f.subscribers(t, 1)
				f.delivered(t)
			})
		})
	}
}

// A call made while an abandoned one is still unanswered is not undone by
// the removal of the abandoned one.
func TestSubscribeAfterAbandonedOne(t *testing.T) {
	for _, k := range subscribeBoth {
		t.Run(k.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, hold := newSubFixture(t)
				seen, release := hold("subscribe")
				ctx, cancel := context.WithCancel(context.Background())
				first := start(func() error { return k.subscribe(ctx, f) })
				await(t, seen, "subscribe")
				second := start(func() error { return k.subscribe(ctxT(t), f) })
				pending(t, second, "second subscribe")
				cancel()
				if err := recvErr(t, first, "first"); !errors.Is(err, context.Canceled) {
					t.Fatalf("got %v", err)
				}
				pending(t, second, "second subscribe")
				release()
				if err := recvErr(t, second, "second"); err != nil {
					t.Fatal(err)
				}
				time.Sleep(100 * time.Millisecond)
				f.subscribers(t, 1)
				f.delivered(t)
			})
		})
	}
}

// A request that ubusd does not answer in time is undone too.
func TestUnansweredSubscribeIsUndone(t *testing.T) {
	for _, k := range subscribeBoth {
		t.Run(k.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, hold := newSubFixture(t, WithRequestTimeout(testTimeout))
				_, release := hold("subscribe")
				defer release()
				if err := k.subscribe(context.Background(), f); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("got %v", err)
				}
				f.subscribers(t, 0)
			})
		})
	}
}

// A concurrent call for the same target reports success only once the
// subscription exists, and its own context bounds its wait.
func TestConcurrentSubscribeSameTarget(t *testing.T) {
	for _, k := range subscribeBoth {
		t.Run(k.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, hold := newSubFixture(t)
				seen, release := hold("subscribe")
				first := start(func() error { return k.subscribe(ctxT(t), f) })
				await(t, seen, "subscribe")
				ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
				defer cancel()
				if err := k.subscribe(ctx, f); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("impatient call: %v", err)
				}
				second := start(func() error { return k.subscribe(ctxT(t), f) })
				pending(t, second, "second subscribe")
				release()
				for _, ch := range []<-chan error{first, second} {
					if err := recvErr(t, ch, "subscribe"); err != nil {
						t.Fatal(err)
					}
				}
				f.subscribers(t, 1)
				f.delivered(t)
			})
		})
	}
}

// A waiting call does not inherit the failure of the one before it.
func TestConcurrentSubscribeAfterFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var armed atomic.Bool
		at, resume := make(chan struct{}), make(chan struct{})
		unblock := sync.OnceFunc(func() { close(resume) })
		f, _ := newSubFixture(t, withHooks(testHooks{registering: func() {
			if armed.CompareAndSwap(true, false) {
				close(at)
				<-resume
			}
		}}))
		defer unblock()
		armed.Store(true)
		first := start(func() error { return f.s.Subscribe(ctxT(t), "none") })
		await(t, at, "subscription")
		second := start(func() error { return f.s.Subscribe(ctxT(t), "none") })
		pending(t, second, "second subscribe")
		unblock()
		for _, ch := range []<-chan error{first, second} {
			if err := recvErr(t, ch, "subscribe"); !errors.Is(err, StatusNotFound) {
				t.Fatalf("got %v", err)
			}
		}
	})
}

// An object that appears while Subscribe is under way does not make it
// fail: the retry the appearance triggers waits for its turn.
func TestSubscribeWhileTargetAppears(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		pub := dialPipeT(t, n)
		var armed atomic.Bool
		at, resume := make(chan struct{}), make(chan struct{})
		unblock := sync.OnceFunc(func() { close(resume) })
		c := dialPipeT(t, n, withHooks(testHooks{registering: func() {
			if armed.CompareAndSwap(true, false) {
				close(at)
				<-resume
			}
		}}))
		defer unblock()
		s, err := c.NewSubscriber(ctxT(t), noopHandler)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Watch(ctxT(t), "absent"); err != nil {
			t.Fatal(err)
		}
		armed.Store(true)
		res := start(func() error { return s.Subscribe(ctxT(t), "late") })
		await(t, at, "subscription")
		if _, err := pub.AddObject(ctxT(t), "late", nil); err != nil {
			t.Fatal(err)
		}
		requireSettled(t, func() bool {
			s.mu.Lock()
			defer s.mu.Unlock()
			sub := s.byPath["late"]
			return sub != nil && sub.queued
		}, "appearance of the object did not queue a retry")
		unblock()
		if err := recvErr(t, res, "Subscribe"); err != nil {
			t.Fatal(err)
		}
		requireSettled(t, func() bool {
			s.mu.Lock()
			defer s.mu.Unlock()
			return !s.byPath["late"].queued
		}, "retry stayed queued after the subscription was answered")
		if n := srv.Subscribers("late"); n != 1 {
			t.Fatalf("%d subscriptions", n)
		}
	})
}

// UnsubscribeID of a subscription still being made leaves nothing behind.
func TestUnsubscribeIDDuringSubscribe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, hold := newSubFixture(t)
		seen, release := hold("subscribe")
		res := start(func() error { return f.s.SubscribeID(ctxT(t), f.obj.ID()) })
		await(t, seen, "subscribe")
		if err := f.s.UnsubscribeID(ctxT(t), f.obj.ID()); err != nil {
			t.Fatal(err)
		}
		release()
		if err := recvErr(t, res, "SubscribeID"); err != nil {
			t.Fatal(err)
		}
		f.subscribers(t, 0)
	})
}

// A subscriber subscribes to a target once, by path and by id together;
// removing one of the two leaves the other.
func TestSubscribeSameTargetBothWays(t *testing.T) {
	for i, first := range subscribeBoth {
		second := subscribeBoth[1-i]
		for _, remove := range subscribeBoth {
			t.Run(first.name+" first, remove "+remove.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					f, _ := newSubFixture(t)
					for _, k := range []func(context.Context, *subFixture) error{first.subscribe, second.subscribe} {
						if err := k(ctxT(t), f); err != nil {
							t.Fatal(err)
						}
					}
					f.subscribers(t, 1)
					f.delivered(t)
					if err := remove.unsubscribe(ctxT(t), f); err != nil {
						t.Fatal(err)
					}
					f.subscribers(t, 1)
					f.delivered(t)
					other := subscribeBoth[0]
					if remove.name == other.name {
						other = subscribeBoth[1]
					}
					if err := other.unsubscribe(ctxT(t), f); err != nil {
						t.Fatal(err)
					}
					f.subscribers(t, 0)
				})
			})
		}
	}
}

// Subscribe of an object that is only watched for does not report success;
// the watch stays.
func TestSubscribeAfterWatchOfMissing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, concurrent := range []bool{false, true} {
			n := newPipeNet(t)
			srv := n.server()
			var armed atomic.Bool
			entered, proceed := make(chan struct{}), make(chan struct{})
			pub := dialPipeT(t, n)
			c := dialPipeT(t, n, withHooks(testHooks{registering: func() {
				if armed.CompareAndSwap(true, false) {
					close(entered)
					<-proceed
				}
			}}))
			s, err := c.NewSubscriber(ctxT(t), noopHandler)
			if err != nil {
				t.Fatal(err)
			}
			if err := s.Watch(ctxT(t), "absent"); err != nil {
				t.Fatal(err)
			}
			var watch <-chan error
			if concurrent {
				armed.Store(true)
				watch = start(func() error { return s.Watch(ctxT(t), "late") })
				await(t, entered, "Watch")
			} else if err := s.Watch(ctxT(t), "late"); err != nil {
				t.Fatal(err)
			}
			res := start(func() error { return s.Subscribe(ctxT(t), "late") })
			if concurrent {
				// Subscribe waits for the Watch under way.
				select {
				case err := <-res:
					t.Fatalf("returned during Watch: %v", err)
				case <-time.After(20 * time.Millisecond):
				}
				close(proceed)
			}
			if err := recvErr(t, res, "Subscribe"); !errors.Is(err, StatusNotFound) {
				t.Fatalf("concurrent=%v: got %v", concurrent, err)
			}
			if concurrent {
				if err := recvErr(t, watch, "Watch"); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := pub.AddObject(ctxT(t), "late", nil); err != nil {
				t.Fatal(err)
			}
			requireSettled(t, func() bool { return srv.Subscribers("late") == 1 }, "late object not subscribed")
			if err := s.Subscribe(ctxT(t), "late"); err != nil {
				t.Fatal(err)
			}
			if n := srv.Subscribers("late"); n != 1 {
				t.Fatalf("%d subscriptions", n)
			}
		}
	})
}

// Calls given up while they wait for another subscription change leave
// nothing waiting, also without a request timeout.
func TestAbandonedWaitersDoNotPileUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, hold := newSubFixture(t, WithRequestTimeout(0))
		seen, release := hold("subscribe")
		defer release()
		first := start(func() error { return f.s.SubscribeID(ctxT(t), f.obj.ID()) })
		await(t, seen, "subscribe")
		before := runtime.NumGoroutine()
		for range 50 {
			ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
			if err := f.s.SubscribeID(ctx, f.obj.ID()); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal(err)
			}
			cancel()
		}
		requireSettled(t, func() bool { return runtime.NumGoroutine() <= before+5 }, "abandoned waiters left goroutines behind")
		release()
		if err := recvErr(t, first, "first"); err != nil {
			t.Fatal(err)
		}
		f.subscribers(t, 1)
	})
}

// Close does not wait for a subscription that ubusd has not answered.
func TestCloseDuringUnansweredSubscribe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, hold := newSubFixture(t, WithRequestTimeout(0))
		seen, release := hold("subscribe")
		defer release()
		res := start(func() error { return f.s.SubscribeID(ctxT(t), f.obj.ID()) })
		await(t, seen, "subscribe")
		closed := start(f.s.Close)
		if err := recvErr(t, closed, "Close"); err != nil {
			t.Fatal(err)
		}
		f.subscribers(t, 0)
		release()
		recvErr(t, res, "SubscribeID")
	})
}

// The retry that the appearance of an object triggers does not wait for a
// connection without bound: in lazy mode it may be the one that dials.
func TestRetryDialIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, err := Dial(ctxT(t), withDial(silentDial(t)), WithLazyConnect(), WithRequestTimeout(testTimeout))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		s := &Subscriber{c: c, byPath: map[string]*subscription{}, byID: map[uint32]*subscription{},
			op: newCtxMutex(), changes: newCtxMutex()}
		s.byPath["late"] = &subscription{path: "late"}
		s.objectAdded("late")
		time.Sleep(testTimeout)
		requireSettled(t, func() bool {
			s.mu.Lock()
			defer s.mu.Unlock()
			return !s.byPath["late"].queued
		}, "retry did not give up on the dial after the request timeout")
	})
}

// The session may be lost while an abandoned subscription is unanswered.
func TestAbandonedSubscribeLostSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		pub := dialPipeT(t, n, WithReconnect(ExponentialBackoff(10*time.Millisecond, 50*time.Millisecond)))
		if _, err := pub.AddObject(ctxT(t), "src", nil); err != nil {
			t.Fatal(err)
		}
		c := dialPipeT(t, n, WithReconnect(ExponentialBackoff(10*time.Millisecond, 50*time.Millisecond)))
		s, err := c.NewSubscriber(ctxT(t), noopHandler)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Watch(ctxT(t), "absent"); err != nil {
			t.Fatal(err)
		}
		seen, release := srv.Hold("subscribe")
		ctx, cancel := context.WithCancel(context.Background())
		res := start(func() error { return s.Subscribe(ctx, "src") })
		await(t, seen, "subscribe")
		cancel()
		if err := recvErr(t, res, "Subscribe"); !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v", err)
		}
		old := c.ID()
		srv.DropClients()
		release()
		time.Sleep(50 * time.Millisecond)
		requireSettled(t, func() bool { id := c.ID(); return id != 0 && id != old && srv.HasPath("src") }, "connection did not come back and re-register src")
		if n := srv.Subscribers("src"); n != 0 {
			t.Fatalf("%d subscriptions restored", n)
		}
		if err := s.Subscribe(ctxT(t), "src"); err != nil {
			t.Fatal(err)
		}
		requireSettled(t, func() bool { return srv.Subscribers("src") == 1 }, "src not subscribed")
	})
}

// Waiting for the connection's object watcher, which another call is
// registering, is bounded by the caller's own context.
func TestSubscribeWaitingForWatcher(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		c := dialPipeT(t, n)
		s, err := c.NewSubscriber(ctxT(t), noopHandler)
		if err != nil {
			t.Fatal(err)
		}
		seen, release := srv.Hold("register")
		first := start(func() error { return s.Watch(ctxT(t), "a") })
		await(t, seen, "register")
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		second := start(func() error { return s.Watch(ctx, "b") })
		if err := recvErr(t, second, "second Watch"); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v", err)
		}
		release()
		if err := recvErr(t, first, "first Watch"); err != nil {
			t.Fatal(err)
		}
	})
}

// Conn.Subscribe does not wait for the removal of what it made once its
// context has ended.
func TestConnSubscribeCancelled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, hold := newSubFixture(t)
		seen, release := hold("subscribe")
		ctx, cancel := context.WithCancel(context.Background())
		res := start(func() error { _, err := f.c.Subscribe(ctx, "src", noopHandler); return err })
		await(t, seen, "subscribe")
		cancel()
		if err := recvErr(t, res, "Subscribe"); !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v", err)
		}
		release()
		f.subscribers(t, 0)
	})
}

// A subscriber closed after its next job was taken does not run the
// handler.
func TestSubscriberCloseAfterTake(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		ctx := ctxT(t)
		var sub atomic.Pointer[Subscriber]
		closed := make(chan struct{})
		c := dialPipeT(t, n, withHooks(testHooks{afterTake: func() {
			if s := sub.Swap(nil); s != nil {
				s.Close()
				close(closed)
			}
		}}))
		pub := dialPipeT(t, n)
		obj, err := pub.AddObject(ctx, "pub", nil)
		if err != nil {
			t.Fatal(err)
		}
		var runs atomic.Int32
		s, err := c.Subscribe(ctx, "pub", func(context.Context, *Request) error { runs.Add(1); return nil })
		if err != nil {
			t.Fatal(err)
		}
		requireSettled(t, obj.HasSubscribers, "subscriber did not attach to the object")
		sub.Store(s)
		if err := obj.Notify(ctx, "n", nil); err != nil {
			t.Fatal(err)
		}
		await(t, closed, "close after take")
		requireSettled(t, func() bool { return c.Stats().BufferedBytes == 0 }, "buffered bytes not released after Close")
		if runs.Load() != 0 {
			t.Fatal("handler ran after Close returned")
		}
	})
}

// Unsubscribe with a context that has already ended still removes the
// subscription at ubusd, and a later subscription is delivered once.
func TestUnsubscribeEndedContext(t *testing.T) {
	for _, k := range subscribeBoth {
		t.Run(k.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, hold := newSubFixture(t)
				if err := k.subscribe(ctxT(t), f); err != nil {
					t.Fatal(err)
				}
				f.subscribers(t, 1)
				seen, release := hold("unsubscribe")
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				if err := k.unsubscribe(ctx, f); !errors.Is(err, context.Canceled) {
					t.Fatalf("unsubscribe: %v", err)
				}
				await(t, seen, "unsubscribe")
				f.subscribers(t, 0)
				// A new subscription is not sent before the removal is over.
				next := start(func() error { return k.subscribe(ctxT(t), f) })
				pending(t, next, "subscribe during the removal")
				release()
				if err := recvErr(t, next, "subscribe"); err != nil {
					t.Fatal(err)
				}
				f.subscribers(t, 1)
				f.delivered(t)
			})
		})
	}
}

// Cancelling Unsubscribe ends the wait only.
func TestUnsubscribeCancelledWhileWaiting(t *testing.T) {
	for _, k := range subscribeBoth {
		t.Run(k.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, hold := newSubFixture(t)
				if err := k.subscribe(ctxT(t), f); err != nil {
					t.Fatal(err)
				}
				seen, release := hold("unsubscribe")
				defer release()
				ctx, cancel := context.WithCancel(context.Background())
				res := start(func() error { return k.unsubscribe(ctx, f) })
				await(t, seen, "unsubscribe")
				cancel()
				if err := recvErr(t, res, "unsubscribe"); !errors.Is(err, context.Canceled) {
					t.Fatalf("got %v", err)
				}
				f.subscribers(t, 0)
			})
		})
	}
}

// A target that goes away before the subscription to it is recorded does
// not leave a path subscription marked as made: it is made again when the
// object returns.
func TestTargetRemovedBeforeSubscribeRecorded(t *testing.T) {
	for _, watch := range []bool{false, true} {
		name := "subscribe"
		if watch {
			name = "watch"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, hold := newSubFixture(t)
				removed := make(chan string, 4)
				var err error
				f.s, err = f.c.NewSubscriber(ctxT(t),
					func(context.Context, *Request) error { f.notes.Add(1); return nil },
					OnTargetRemoved(func(_ uint32, path string) { removed <- path }))
				if err != nil {
					t.Fatal(err)
				}
				seen, release := hold("subscribe")
				res := start(func() error {
					if watch {
						return f.s.Watch(ctxT(t), "src")
					}
					return f.s.Subscribe(ctxT(t), "src")
				})
				await(t, seen, "subscribe")
				// The notice reaches the subscriber before the status.
				if err := f.obj.Close(); err != nil {
					t.Fatal(err)
				}
				release()
				err = recvErr(t, res, name)
				if watch && err != nil || !watch && !errors.Is(err, StatusNotFound) {
					t.Fatalf("got %v", err)
				}
				if !watch {
					if err := f.s.Watch(ctxT(t), "src"); err != nil {
						t.Fatal(err)
					}
				}
				select {
				case path := <-removed:
					if path != "src" {
						t.Fatalf("removed %q", path)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("OnTargetRemoved not called")
				}
				f.obj, err = dialPipeT(t, f.net).AddObject(ctxT(t), "src", nil)
				if err != nil {
					t.Fatal(err)
				}
				f.subscribers(t, 1)
				f.delivered(t)
			})
		})
	}
}

// ubusd lists a subscriber that subscribed twice twice and sends it the
// notification twice: NotifyWait reports it once, done when both are
// answered.
func TestNotifyWaitDuplicateSubscriber(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		obj, err := dialPipeT(t, n).AddObject(ctxT(t), "src", nil)
		if err != nil {
			t.Fatal(err)
		}
		p := newRawPeerPipe(t, srv)
		p.send(msgAddObject, 1, 0, nil)
		id := binary.BigEndian.Uint32(p.recv().attrs[attrObjID])
		p.recv()
		for seq := uint16(2); seq <= 3; seq++ {
			p.send(msgSubscribe, seq, 0, rawAttrs(nil).u32(attrObjID, id).u32(attrTarget, obj.ID()))
			if st := p.recv(); st.typ != msgStatus || binary.BigEndian.Uint32(st.attrs[attrStatus]) != 0 {
				t.Fatal("subscribe failed")
			}
		}
		var results []NotifyResult
		res := start(func() (err error) {
			results, err = obj.NotifyWait(ctxT(t), "n", nil)
			return err
		})
		first, second := p.recv(), p.recv()
		p.replyData(first, blobmsg.Table{{Name: "n", Value: int32(1)}})
		p.replyStatus(first, StatusNoData)
		pending(t, res, "NotifyWait with one delivery unanswered")
		p.replyData(second, blobmsg.Table{{Name: "n", Value: int32(2)}})
		p.replyStatus(second, StatusOK)
		if err := recvErr(t, res, "NotifyWait"); err != nil {
			t.Fatal(err)
		}
		if len(results) != 1 || results[0].Subscriber != id || !results[0].Done ||
			results[0].Status != StatusNoData || len(results[0].Data) != 2 {
			t.Fatalf("results: %+v", results)
		}
	})
}

// A path that is already subscribed does not make Subscribe or Watch
// report success on a connection that is closed.
func TestSubscribeKnownPathAfterConnClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		ctx := ctxT(t)
		pub := dialPipeT(t, n)
		if _, err := pub.AddObject(ctx, "svc", nil); err != nil {
			t.Fatal(err)
		}
		c := dialPipeT(t, n)
		sub, err := c.NewSubscriber(ctx, func(context.Context, *Request) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		if err := sub.Subscribe(ctx, "svc"); err != nil {
			t.Fatal(err)
		}
		c.Close()
		if err := sub.Watch(ctx, "svc"); !errors.Is(err, ErrClosed) {
			t.Fatalf("Watch after Conn.Close: %v", err)
		}
		if err := sub.Subscribe(ctx, "svc"); !errors.Is(err, ErrClosed) {
			t.Fatalf("Subscribe after Conn.Close: %v", err)
		}
	})
}

// Subscribe of an already subscribed path fails once the session holding
// the subscription is lost and the target is gone with it.
func TestSubscribeKnownPathAfterLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		ctx := ctxT(t)
		pub := dialPipeT(t, n)
		if _, err := pub.AddObject(ctx, "svc", nil); err != nil {
			t.Fatal(err)
		}
		c := dialPipeT(t, n)
		sub, err := c.NewSubscriber(ctx, func(context.Context, *Request) error { return nil })
		if err != nil {
			t.Fatal(err)
		}
		if err := sub.Subscribe(ctx, "svc"); err != nil {
			t.Fatal(err)
		}
		srv.DropClients()
		requireSettled(t, func() bool { return c.ID() == 0 }, "connection did not notice the loss of ubusd")
		if err := sub.Subscribe(ctx, "svc"); !errors.Is(err, ErrConnectionLost) {
			t.Fatalf("Subscribe after the connection was lost: %v", err)
		}
	})
}

// watchedRetryFixture watches a missing path, then publishes it while
// ubusd keeps back the answer to every subscribe, so that subscribing it
// times out.
const watchedRetryRequestTimeout = 150 * time.Millisecond

func watchedRetryFixture(t *testing.T, opts ...Option) (srv *fakeubusd.Server, c *Conn, sub *Subscriber, obj *Object, release func()) {
	t.Helper()
	n := newPipeNet(t)
	srv = n.server()
	ctx := ctxT(t)
	c = dialPipeT(t, n, append([]Option{WithRequestTimeout(watchedRetryRequestTimeout)}, opts...)...)
	var err error
	if sub, err = c.NewSubscriber(ctx, noopHandler); err != nil {
		t.Fatal(err)
	}
	if err := sub.Watch(ctx, "late"); err != nil {
		t.Fatal(err)
	}
	seen, release := srv.Hold("subscribe")
	t.Cleanup(release)
	pub := dialPipeT(t, n)
	if obj, err = pub.AddObject(ctx, "late", nil); err != nil {
		t.Fatal(err)
	}
	await(t, seen, "subscribe")
	return srv, c, sub, obj, release
}

func subscriptionFailure(c *Conn, path string) *RestoreFailure {
	for _, f := range c.RestoreStatus() {
		if f.Kind == "subscription" && f.Name == path {
			return &f
		}
	}
	return nil
}

// A watched path whose subscription fails when its object appears is
// retried, reported in RestoreStatus meanwhile, and subscribed in the end.
func TestWatchRetriesFailedSubscribe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const retryDelay = 20 * time.Millisecond
		srv, c, _, _, release := watchedRetryFixture(t, WithRestoreRetry(100, func(int) time.Duration { return retryDelay }))
		time.Sleep(watchedRetryRequestTimeout)
		requireSettled(t, func() bool { return subscriptionFailure(c, "late") != nil }, "failed subscription not reported")
		release()
		time.Sleep(retryDelay)
		requireSettled(t, func() bool { return srv.Subscribers("late") == 1 }, "late object not subscribed after the retry")
		requireSettled(t, func() bool { return subscriptionFailure(c, "late") == nil }, "subscription failure not cleared")
	})
}

// Retries are bounded by WithRestoreRetry, and Unsubscribe removes the
// failure from RestoreStatus.
func TestWatchRetryGivesUpAndUnsubscribe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const retryDelay = 10 * time.Millisecond
		srv, c, sub, _, release := watchedRetryFixture(t, WithRestoreRetry(1, func(int) time.Duration { return retryDelay }))
		time.Sleep(2*watchedRetryRequestTimeout + retryDelay + time.Millisecond)
		requireSettled(t, func() bool { f := subscriptionFailure(c, "late"); return f != nil && f.GaveUp }, "subscription failure did not reach GaveUp")
		if f := subscriptionFailure(c, "late"); f.Attempts != 2 {
			t.Fatalf("attempts: %+v", f)
		}
		if err := sub.Unsubscribe(ctxT(t), "late"); err != nil {
			t.Fatal(err)
		}
		if f := subscriptionFailure(c, "late"); f != nil {
			t.Fatalf("after Unsubscribe: %+v", f)
		}
		release()
		settle()
		if n := srv.Subscribers("late"); n != 0 {
			t.Fatalf("%d subscribers after Unsubscribe", n)
		}
	})
}

// Shutdown ends the retries without waiting for them.
func TestWatchRetryEndsWithShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, c, _, _, _ := watchedRetryFixture(t, WithRestoreRetry(1000, func(int) time.Duration { return time.Hour }))
		time.Sleep(watchedRetryRequestTimeout)
		requireSettled(t, func() bool { return subscriptionFailure(c, "late") != nil }, "failed subscription not reported")
		if err := c.Shutdown(shortCtx(t, quick)); err != nil {
			t.Fatal(err)
		}
	})
}

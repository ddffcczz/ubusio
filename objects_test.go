package ubusio

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
)

func echoMethods() []Method {
	return []Method{
		{Name: "echo", Args: []ArgSignature{{Name: "msg", Type: blobmsg.TypeString}}, Handler: func(ctx context.Context, r *Request) error {
			s, _ := r.Args.String("msg")
			return r.Reply(blobmsg.Table{{Name: "msg", Value: s}, {Name: "user", Value: r.User}, {Name: "caller", Value: int64(r.CallerID)}})
		}},
		{Name: "multi", Handler: func(ctx context.Context, r *Request) error {
			for i := range 3 {
				if err := r.Reply(map[string]any{"i": i}); err != nil {
					return err
				}
			}
			return nil
		}},
		{Name: "fail", Handler: func(ctx context.Context, r *Request) error { return StatusPermissionDenied }},
		{Name: "err", Handler: func(ctx context.Context, r *Request) error { return errors.New("secret detail") }},
		{Name: "panic", Handler: func(ctx context.Context, r *Request) error { panic("boom") }},
		{Name: "later", Handler: func(ctx context.Context, r *Request) error {
			r.Defer()
			go func() {
				time.Sleep(20 * time.Millisecond)
				r.Reply(map[string]any{"late": true})
				r.Complete(nil)
			}()
			return StatusUnknownError // ignored
		}},
	}
}

func TestObjectCalls(t *testing.T) {
	srv := startServer(t)
	srv.User, srv.Group = "alice", "staff"
	server := dialT(t, srv)
	client := dialT(t, srv)
	ctx := ctxT(t)

	obj, err := server.AddObject(ctx, "test.echo", echoMethods())
	if err != nil {
		t.Fatal(err)
	}
	if obj.ID() == 0 || obj.Path() != "test.echo" {
		t.Fatal("object id/path")
	}

	r, err := client.Call(ctx, "test.echo", "echo", map[string]any{"msg": "hi"})
	if err != nil {
		t.Fatal(err)
	}
	if s, _ := r.String("msg"); s != "hi" {
		t.Fatalf("echo: %v", r)
	}
	if u, _ := r.String("user"); u != "alice" {
		t.Fatalf("user: %v", r)
	}
	if id, _ := r.Int("caller"); uint32(id) != client.ID() {
		t.Fatalf("caller %d want %d", id, client.ID())
	}

	if _, err := client.Call(ctx, "test.echo", "multi", nil); !errors.Is(err, ErrMultipleReplies) {
		t.Fatalf("Call on a multi-reply method: %v", err)
	}
	many, err := client.CallMany(ctx, "test.echo", "multi", nil)
	if err != nil || len(many) != 3 {
		t.Fatalf("CallMany: %v %v", many, err)
	}
	var into struct {
		Msg    string `blobmsg:"msg"`
		User   string `blobmsg:"user"`
		Caller int64  `blobmsg:"caller"`
	}
	if err := client.CallInto(ctx, "test.echo", "echo", map[string]any{"msg": "s"}, &into); err != nil || into.Msg != "s" || into.User != "alice" {
		t.Fatalf("CallInto: %+v %v", into, err)
	}
	var got []int64
	err = client.CallEach(ctx, "test.echo", "multi", nil, func(t blobmsg.Table) error {
		v, _ := t.Int("i")
		got = append(got, v)
		return nil
	})
	if err != nil || !reflect.DeepEqual(got, []int64{0, 1, 2}) {
		t.Fatalf("multi: %v %v", got, err)
	}

	if _, err := client.Call(ctx, "test.echo", "fail", nil); !errors.Is(err, StatusPermissionDenied) {
		t.Fatalf("fail: %v", err)
	}
	_, err = client.Call(ctx, "test.echo", "err", nil)
	if !errors.Is(err, StatusUnknownError) {
		t.Fatalf("err: %v", err)
	}
	if _, err := client.Call(ctx, "test.echo", "panic", nil); !errors.Is(err, StatusUnknownError) {
		t.Fatalf("panic: %v", err)
	}
	if _, err := client.Call(ctx, "test.echo", "nope", nil); !errors.Is(err, StatusMethodNotFound) {
		t.Fatalf("unknown method: %v", err)
	}
	r, err = client.Call(ctx, "test.echo", "later", nil)
	if b, _ := r.Bool("late"); err != nil || !b {
		t.Fatalf("deferred: %v %v", r, err)
	}

	// CallEach stops at the callback's error.
	stop := errors.New("stop")
	n := 0
	err = client.CallEach(ctx, "test.echo", "multi", nil, func(blobmsg.Table) error { n++; return stop })
	if !errors.Is(err, stop) || n != 1 {
		t.Fatalf("callback error: %v n=%d", err, n)
	}

	objs, err := client.Objects(ctx, "test.echo")
	if err != nil || len(objs) != 1 {
		t.Fatal(objs, err)
	}
	if objs[0].Signature[0].Name != "echo" || objs[0].Signature[0].Args[0] != (ArgSignature{"msg", blobmsg.TypeString}) {
		t.Fatalf("signature %+v", objs[0].Signature)
	}

	if _, err := server.AddObject(ctx, "test.echo", echoMethods()); !errors.Is(err, StatusInvalidArgument) {
		t.Fatalf("duplicate path: %v", err)
	}
	if err := obj.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Call(ctx, "test.echo", "echo", nil); !errors.Is(err, StatusNotFound) {
		t.Fatalf("after remove: %v", err)
	}
}

func TestAddObjectValidation(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv)
	ctx := ctxT(t)
	h := func(context.Context, *Request) error { return nil }
	cases := []struct {
		path    string
		methods []Method
	}{
		{"", nil},
		{"a*", nil},
		{"a", []Method{{Name: "", Handler: h}}},
		{"a", []Method{{Name: "m"}}},
		{"a", []Method{{Name: "m", Handler: h}, {Name: "m", Handler: h}}},
		{"a", []Method{{Name: "m", Handler: h, Args: []ArgSignature{{Name: ""}}}}},
	}
	for i, tc := range cases {
		if _, err := c.AddObject(ctx, tc.path, tc.methods); err == nil {
			t.Fatalf("case %d accepted", i)
		}
	}
	if _, err := c.AddObject(ctx, "empty", nil); err != nil {
		t.Fatal(err)
	}
}

// TestObjectRepliesRaw checks the frames our object handlers produce
// against a hand-written client.
func TestObjectRepliesRaw(t *testing.T) {
	srv := startServer(t)
	server := dialT(t, srv)
	ctx := ctxT(t)
	obj, err := server.AddObject(ctx, "raw.obj", echoMethods())
	if err != nil {
		t.Fatal(err)
	}
	p := newRawPeer(t, srv)
	args, _ := blobmsg.Marshal(map[string]any{"msg": "x"})
	p.send(msgInvoke, 77, obj.ID(), rawAttrs(nil).u32(attrObjID, obj.ID()).str(attrMethod, "echo").raw(attrData, args))
	d := p.recv()
	st := p.recv()
	if d.typ != msgData || d.seq != 77 || d.peer != obj.ID() {
		t.Fatalf("data frame: %+v", d)
	}
	if binary.BigEndian.Uint32(d.attrs[attrObjID]) != obj.ID() {
		t.Fatal("data objid")
	}
	if st.typ != msgStatus || st.seq != 77 || st.peer != obj.ID() || binary.BigEndian.Uint32(st.attrs[attrStatus]) != 0 {
		t.Fatalf("status frame: %+v", st)
	}
	// Invalid data is answered with INVALID_ARGUMENT.
	p.send(msgInvoke, 78, obj.ID(), rawAttrs(nil).u32(attrObjID, obj.ID()).str(attrMethod, "echo").raw(attrData, []byte{0x85, 0, 0, 5, 0}))
	st = p.recv()
	if st.typ != msgStatus || binary.BigEndian.Uint32(st.attrs[attrStatus]) != uint32(StatusInvalidArgument) {
		t.Fatalf("invalid data: %+v", st)
	}
}

func TestHandlerOverload(t *testing.T) {
	srv := startServer(t)
	server := dialT(t, srv, WithHandlerWorkers(1, 1))
	client := dialT(t, srv)
	ctx := ctxT(t)
	release := make(chan struct{})
	started := make(chan struct{}, 10)
	_, err := server.AddObject(ctx, "slow", []Method{{Name: "m", Handler: func(ctx context.Context, r *Request) error {
		started <- struct{}{}
		<-release
		return nil
	}}})
	if err != nil {
		t.Fatal(err)
	}
	errs := make(chan error, 3)
	go func() { _, err := client.Call(ctx, "slow", "m", nil); errs <- err }()
	<-started // worker busy
	go func() { _, err := client.Call(ctx, "slow", "m", nil); errs <- err }()
	time.Sleep(50 * time.Millisecond) // second call sits in the queue
	_, err = client.Call(ctx, "slow", "m", nil)
	if !errors.Is(err, StatusNoMemory) {
		t.Fatalf("overloaded call: %v", err)
	}
	close(release)
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
}

func TestEvents(t *testing.T) {
	srv := startServer(t)
	// The queue must hold the whole burst: overflow drops events by design.
	a := dialT(t, srv, WithHandlerWorkers(4, 1024))
	b := dialT(t, srv)
	ctx := ctxT(t)

	var mu sync.Mutex
	var got []string
	l, err := a.Listen(ctx, func(ev Event) {
		v, _ := ev.Data.Int("n")
		mu.Lock()
		got = append(got, fmt.Sprintf("%s:%d", ev.Type, v))
		mu.Unlock()
	}, "net.*", "exact")
	if err != nil {
		t.Fatal(err)
	}
	const n = 200
	for i := range n {
		if err := b.Send(ctx, "net.up", map[string]any{"n": i}); err != nil {
			t.Fatal(err)
		}
	}
	b.Send(ctx, "exact", map[string]any{"n": -1})
	b.Send(ctx, "exactly", map[string]any{"n": -2}) // no match
	b.Send(ctx, "other", nil)                       // no match
	a.Send(ctx, "net.self", nil)                    // not looped back
	waitFor(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(got) >= n+1 })
	time.Sleep(20 * time.Millisecond)
	mu.Lock()
	if len(got) != n+1 {
		t.Fatalf("got %d events: %v", len(got), got[n-1:])
	}
	for i := range n {
		if got[i] != fmt.Sprintf("net.up:%d", i) {
			t.Fatalf("order broken at %d: %s", i, got[i])
		}
	}
	if got[n] != "exact:-1" {
		t.Fatalf("last %s", got[n])
	}
	mu.Unlock()

	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if srv.PatternCount() != 0 {
		t.Fatalf("patterns left: %d", srv.PatternCount())
	}

	// "*" matches everything.
	all := make(chan string, 10)
	if _, err := a.Listen(ctx, func(ev Event) { all <- ev.Type }, "*"); err != nil {
		t.Fatal(err)
	}
	b.Send(ctx, "anything", nil)
	if typ := <-all; typ != "anything" {
		t.Fatal(typ)
	}

	for _, p := range []string{"", "a\x00"} {
		if _, err := a.Listen(ctx, func(Event) {}, p); !errors.Is(err, ErrInvalidName) {
			t.Fatalf("pattern %q: %v", p, err)
		}
	}
	if _, err := a.Listen(ctx, func(Event) {}); err == nil {
		t.Fatal("no patterns accepted")
	}
	if err := b.Send(ctx, "", nil); !errors.Is(err, ErrInvalidName) {
		t.Fatal(err)
	}
	if err := b.Send(ctx, "x", []any{1}); err == nil {
		t.Fatal("array data accepted")
	}
	if err := b.Send(ctx, "ubus.reserved", nil); !errors.Is(err, StatusPermissionDenied) {
		t.Fatal(err)
	}
}

func TestListenerDropsWhenSlow(t *testing.T) {
	srv := startServer(t)
	a := dialT(t, srv, WithHandlerWorkers(1, 2))
	b := dialT(t, srv)
	ctx := ctxT(t)
	block := make(chan struct{})
	var count atomic.Int32
	l, err := a.Listen(ctx, func(Event) { <-block; count.Add(1) }, "e")
	if err != nil {
		t.Fatal(err)
	}
	for range 10 {
		b.Send(ctx, "e", nil)
	}
	waitFor(t, func() bool { return l.Dropped() > 0 })
	close(block)
	waitFor(t, func() bool { return int(count.Load())+int(l.Dropped()) == 10 })
}

func TestSubscriptions(t *testing.T) {
	srv := startServer(t)
	pub := dialT(t, srv)
	subc := dialT(t, srv)
	ctx := ctxT(t)

	active := make(chan bool, 10)
	obj, err := pub.AddObject(ctx, "svc", nil, OnSubscribers(func(a bool) { active <- a }))
	if err != nil {
		t.Fatal(err)
	}

	notes := make(chan string, 100)
	removed := make(chan string, 10)
	sub, err := subc.NewSubscriber(ctx, func(ctx context.Context, r *Request) error {
		v, _ := r.Args.String("v")
		notes <- r.Method + ":" + v
		if r.Method == "ask" {
			r.Reply(map[string]any{"answer": 42})
			return StatusNoData
		}
		return nil
	}, OnTargetRemoved(func(id uint32, path string) { removed <- path }))
	if err != nil {
		t.Fatal(err)
	}
	if err := sub.Subscribe(ctx, "missing"); !errors.Is(err, StatusNotFound) {
		t.Fatalf("subscribe missing: %v", err)
	}
	if err := sub.Subscribe(ctx, "svc"); err != nil {
		t.Fatal(err)
	}
	if !<-active || !obj.HasSubscribers() {
		t.Fatal("not active")
	}

	for i := range 50 {
		if err := obj.Notify(ctx, "tick", map[string]any{"v": fmt.Sprint(i)}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 50 {
		if n := <-notes; n != fmt.Sprintf("tick:%d", i) {
			t.Fatalf("notification %d: %s", i, n)
		}
	}

	res, err := obj.NotifyWait(ctx, "ask", map[string]any{"v": "q"})
	if err != nil {
		t.Fatal(err)
	}
	if <-notes != "ask:q" {
		t.Fatal("ask not delivered")
	}
	if len(res) != 1 || res[0].Subscriber != sub.ID() || !res[0].Done || res[0].Status != StatusNoData || len(res[0].Data) != 1 {
		t.Fatalf("results %+v", res)
	}
	if v, _ := res[0].Data[0].Int("answer"); v != 42 {
		t.Fatalf("answer %v", res[0].Data)
	}

	// Target removal and re-publication: the path subscription follows.
	if err := obj.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if p := <-removed; p != "svc" {
		t.Fatalf("removed %q", p)
	}
	obj2, err := pub.AddObject(ctx, "svc", nil, OnSubscribers(func(a bool) { active <- a }))
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, obj2.HasSubscribers)
	obj2.Notify(ctx, "again", nil)
	if n := <-notes; n != "again:" {
		t.Fatal(n)
	}

	if err := sub.Unsubscribe(ctx, "svc"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return !obj2.HasSubscribers() })
	res, err = obj2.NotifyWait(ctx, "none", nil)
	if err != nil || len(res) != 0 {
		t.Fatalf("no subscribers: %v %v", res, err)
	}

	// Watch waits for an object that does not exist yet.
	if err := sub.Watch(ctx, "later"); err != nil {
		t.Fatal(err)
	}
	late, err := pub.AddObject(ctx, "later", nil)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, late.HasSubscribers)

	// Subscription by id.
	if err := sub.SubscribeID(ctx, obj2.ID()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, obj2.HasSubscribers)
	if err := sub.UnsubscribeID(ctx, obj2.ID()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return !obj2.HasSubscribers() })

	if err := sub.Close(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return !late.HasSubscribers() })
}

func TestNotifyWaitTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		pub := dialPipeT(t, n)
		subc := dialPipeT(t, n)
		ctx := ctxT(t)
		obj, _ := pub.AddObject(ctx, "svc", nil)
		block := make(chan struct{})
		defer close(block)
		sub, _ := subc.NewSubscriber(ctx, func(ctx context.Context, r *Request) error { <-block; return nil })
		if err := sub.Subscribe(ctx, "svc"); err != nil {
			t.Fatal(err)
		}
		requireSettled(t, obj.HasSubscribers, "subscriber did not attach to the object")
		short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		res, err := obj.NotifyWait(short, "x", nil)
		if !errors.Is(err, context.DeadlineExceeded) || len(res) != 1 || res[0].Done {
			t.Fatalf("%+v %v", res, err)
		}
	})
}

func waitFor(t testing.TB, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func TestReplyBeforeCompleteOrdering(t *testing.T) {
	srv := startServer(t)
	server := dialT(t, srv)
	client := dialT(t, srv)
	ctx := ctxT(t)
	replied := make(chan error, 1)
	_, err := server.AddObject(ctx, "race", []Method{{Name: "m", Handler: func(ctx context.Context, r *Request) error {
		r.Defer()
		start := make(chan struct{})
		go func() { <-start; replied <- r.Reply(map[string]any{"x": 1}) }()
		go func() { <-start; r.Complete(nil) }()
		close(start)
		return nil
	}}})
	if err != nil {
		t.Fatal(err)
	}
	for range 100 {
		got, err := client.Call(ctx, "race", "m", nil)
		if err != nil {
			t.Fatal(err)
		}
		rerr := <-replied
		if rerr == nil && got == nil {
			t.Fatal("Reply succeeded but its data arrived after the status")
		}
		if rerr != nil && !errors.Is(rerr, ErrAlreadyCompleted) {
			t.Fatal(rerr)
		}
	}
}

// Removing an object frees the slots its queued calls held in the shared
// handler queue, so that the calls of other objects are not refused for
// overload.
func TestObjectRemoveFreesSharedQueue(t *testing.T) {
	srv := startServer(t)
	server := dialT(t, srv, WithHandlerWorkers(1, 2))
	client := dialT(t, srv)
	ctx := ctxT(t)
	release := make(chan struct{})
	started := make(chan struct{}, 10)
	blocking := []Method{{Name: "m", Handler: func(ctx context.Context, r *Request) error {
		started <- struct{}{}
		<-release
		return nil
	}}}
	if _, err := server.AddObject(ctx, "busy", blocking); err != nil {
		t.Fatal(err)
	}
	gone, err := server.AddObject(ctx, "gone", blocking)
	if err != nil {
		t.Fatal(err)
	}
	errs := make(chan error, 4)
	call := func(path string) {
		go func() { _, err := client.Call(ctx, path, "m", nil); errs <- err }()
	}
	call("busy")
	<-started // the only worker is busy
	call("gone")
	call("gone")
	waitFor(t, func() bool { return len(server.worker.jobs) == 2 })
	if err := gone.Close(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := <-errs; !errors.Is(err, StatusNotFound) {
			t.Fatalf("call of the removed object: %v", err)
		}
	}
	if n := len(server.worker.jobs); n != 0 {
		t.Fatalf("%d jobs of the removed object left in the shared queue", n)
	}
	call("busy")
	waitFor(t, func() bool { return len(server.worker.jobs) == 1 })
	close(release)
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
}

// HasSubscribers and OnSubscribers follow the subscribers of the current
// session: they end when the session is lost and come back when ubusd
// reports subscribers to the restored object.
func TestSubscribersEndWithSession(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	active := make(chan bool, 10)
	pub := dialT(t, srv, fastBackoff())
	obj, err := pub.AddObject(ctx, "svc", nil, OnSubscribers(func(a bool) { active <- a }))
	if err != nil {
		t.Fatal(err)
	}
	subc := dialT(t, srv, fastBackoff())
	sub, err := subc.NewSubscriber(ctx, func(context.Context, *Request) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	if err := sub.Subscribe(ctx, "svc"); err != nil {
		t.Fatal(err)
	}
	next := func() bool {
		t.Helper()
		select {
		case a := <-active:
			return a
		case <-time.After(5 * time.Second):
			t.Fatal("no OnSubscribers callback")
			return false
		}
	}
	if !next() || !obj.HasSubscribers() {
		t.Fatal("not active")
	}
	srv.Close()
	if next() {
		t.Fatal("OnSubscribers(true) after the session was lost")
	}
	if obj.ID() != 0 || obj.HasSubscribers() {
		t.Fatalf("after the session was lost: id %d, HasSubscribers %v", obj.ID(), obj.HasSubscribers())
	}
	srv = restart(t, srv)
	waitFor(t, func() bool { return srv.Subscribers("svc") == 1 })
	if !next() {
		t.Fatal("OnSubscribers(false) after the subscription was restored")
	}
	waitFor(t, obj.HasSubscribers)
}

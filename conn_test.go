package ubusio

import (
	"context"
	"encoding/binary"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
)

func TestDialHello(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv)
	if c.ID() == 0 {
		t.Fatal("no client id")
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if c.ID() != 0 {
		t.Fatal("id after close")
	}
	if _, err := c.Lookup(ctxT(t), "x"); !errors.Is(err, ErrClosed) {
		t.Fatalf("after close: %v", err)
	}
}

func TestDialErrors(t *testing.T) {
	if _, err := Dial(ctxT(t), WithSocketPath("/nonexistent/ubus.sock")); err == nil {
		t.Fatal("dial to missing socket succeeded")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	srv := startServer(t)
	if _, err := Dial(ctx, WithSocketPath(srv.Path())); err == nil {
		t.Fatal("dial with cancelled context succeeded")
	}
}

func TestLookupAndObjects(t *testing.T) {
	srv := startServer(t)
	peer := newRawPeer(t, srv)
	idA := peer.addObject("test.a")
	idB := peer.addObject("test.b")
	idX := peer.addObject("other")
	c := dialT(t, srv)
	ctx := ctxT(t)

	id, err := c.Lookup(ctx, "test.a")
	if err != nil || id != idA {
		t.Fatalf("lookup: %d %v (want %d)", id, err, idA)
	}
	if _, err := c.Lookup(ctx, "missing"); !errors.Is(err, StatusNotFound) {
		t.Fatalf("missing: %v", err)
	}
	if _, err := c.Lookup(ctx, "test*"); !errors.Is(err, ErrMultipleObjects) {
		t.Fatalf("ambiguous wildcard lookup: %v", err)
	}
	if id, err := c.Lookup(ctx, "oth*"); err != nil || id != idX {
		t.Fatalf("unique wildcard lookup: %d %v", id, err)
	}
	if _, err := c.Lookup(ctx, "zzz*"); !errors.Is(err, StatusNotFound) {
		t.Fatalf("empty wildcard lookup: %v", err)
	}
	if _, err := c.Lookup(ctx, ""); !errors.Is(err, ErrInvalidName) {
		t.Fatalf("empty lookup: %v", err)
	}

	objs, err := c.Objects(ctx, "test.*")
	if err != nil {
		t.Fatal(err)
	}
	if len(objs) != 2 || objs[0].ID != idA || objs[1].ID != idB {
		t.Fatalf("prefix: %+v", objs)
	}
	want := []MethodSignature{{Name: "m", Args: []ArgSignature{{Name: "n", Type: blobmsg.TypeInt32}}}}
	if !reflect.DeepEqual(objs[0].Signature, want) || objs[0].TypeID == 0 {
		t.Fatalf("signature: %+v", objs[0])
	}
	all, err := c.Objects(ctx, "")
	if err != nil || len(all) != 3 || all[0].ID != idX {
		t.Fatalf("all: %+v %v", all, err)
	}
	none, err := c.Objects(ctx, "nothing*")
	if err != nil || none == nil || len(none) != 0 {
		t.Fatalf("none: %#v %v", none, err)
	}
	exact, err := c.Objects(ctx, "other")
	if err != nil || len(exact) != 1 {
		t.Fatalf("exact: %+v %v", exact, err)
	}
}

func TestCallRaw(t *testing.T) {
	srv := startServer(t)
	peer := newRawPeer(t, srv)
	objID := peer.addObject("svc")
	c := dialT(t, srv)

	go func() {
		inv := peer.recv()
		if inv.typ != msgInvoke || cstrAttr(inv.attrs[attrMethod]) != "m" || inv.peer != c.ID() {
			peer.replyStatus(inv, StatusInvalidArgument)
			return
		}
		args, err := blobmsg.Unmarshal(inv.attrs[attrData])
		n, _ := args.Int("n")
		if err != nil || n != 41 {
			peer.replyStatus(inv, StatusInvalidArgument)
			return
		}
		peer.replyData(inv, blobmsg.Table{{Name: "r", Value: int32(n + 1)}})
		peer.replyData(inv, blobmsg.Table{{Name: "r", Value: "second"}})
		peer.replyStatus(inv, StatusOK)
	}()
	var got []blobmsg.Table
	err := c.CallEach(ctxT(t), "svc", "m", map[string]any{"n": 41}, func(t blobmsg.Table) error {
		got = append(got, t)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []blobmsg.Table{{{Name: "r", Value: int32(42)}}, {{Name: "r", Value: "second"}}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v", got)
	}

	// Error status from the object owner.
	go func() {
		inv := peer.recv()
		peer.replyStatus(inv, StatusPermissionDenied)
	}()
	_, err = c.CallID(ctxT(t), objID, "m", nil)
	if !errors.Is(err, StatusPermissionDenied) {
		t.Fatalf("status: %v", err)
	}
	ue, isError := errors.AsType[*Error](err)
	if !isError || ue.Op != "call" || ue.Method != "m" {
		t.Fatalf("error type: %#v", err)
	}
}

func TestCallNotFoundAndCacheRefresh(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv)
	ctx := ctxT(t)
	if _, err := c.Call(ctx, "nope", "m", nil); !errors.Is(err, StatusNotFound) {
		t.Fatalf("missing object: %v", err)
	}
	if _, err := c.CallID(ctx, 0x12345678, "m", nil); !errors.Is(err, StatusNotFound) {
		t.Fatalf("missing id: %v", err)
	}

	// Object re-registered with a new id: the cached id is refreshed.
	p1 := newRawPeer(t, srv)
	p1.addObject("svc")
	serveOnce := func(p *rawPeer) {
		inv := p.recv()
		p.replyData(inv, blobmsg.Table{{Name: "ok", Value: true}})
		p.replyStatus(inv, StatusOK)
	}
	go serveOnce(p1)
	if _, err := c.Call(ctx, "svc", "m", nil); err != nil {
		t.Fatal(err)
	}
	p1.nc.Close()
	for srv.HasPath("svc") {
		time.Sleep(time.Millisecond)
	}
	p2 := newRawPeer(t, srv)
	p2.addObject("svc")
	go serveOnce(p2)
	r, err := c.Call(ctx, "svc", "m", nil)
	if err != nil {
		t.Fatal(err)
	}
	if b, _ := r.Bool("ok"); !b {
		t.Fatalf("reply %v", r)
	}
}

func TestCallHandlerNotFoundIsNotRetried(t *testing.T) {
	srv := startServer(t)
	peer := newRawPeer(t, srv)
	peer.addObject("svc")
	c := dialT(t, srv)
	ctx := ctxT(t)
	var calls int
	var mu sync.Mutex
	go func() {
		for range 2 {
			inv := peer.recv()
			mu.Lock()
			calls++
			mu.Unlock()
			peer.replyStatus(inv, StatusNotFound)
		}
	}()
	for range 2 {
		if _, err := c.Call(ctx, "svc", "m", nil); !errors.Is(err, StatusNotFound) {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if calls != 2 {
		t.Fatalf("handler ran %d times, want 2", calls)
	}
}

func TestMessageTooLarge(t *testing.T) {
	srv := startServer(t)
	peer := newRawPeer(t, srv)
	objID := peer.addObject("svc")
	c := dialT(t, srv)
	big := strings.Repeat("x", DefaultMaxMessageSize)
	_, err := c.CallID(ctxT(t), objID, "m", map[string]any{"s": big})
	if !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("got %v", err)
	}
	if strings.Contains(err.Error(), "xxxx") {
		t.Fatal("error contains payload")
	}
	// The connection is still usable.
	if _, err := c.Lookup(ctxT(t), "svc"); err != nil {
		t.Fatal(err)
	}

	// Just under the limit goes through.
	go func() {
		inv := peer.recv()
		peer.replyStatus(inv, StatusOK)
	}()
	fit := strings.Repeat("y", DefaultMaxMessageSize-200)
	if _, err := c.CallID(ctxT(t), objID, "m", map[string]any{"s": fit}); err != nil {
		t.Fatal(err)
	}
}

func TestCallTimeoutAndLateReply(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		peer := newRawPeerPipe(t, srv)
		objID := peer.addObject("svc")
		c := dialPipeT(t, n)

		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		_, err := c.CallID(ctx, objID, "m", nil)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v", err)
		}
		// The late reply is discarded; the next call works.
		inv := peer.recv()
		peer.replyStatus(inv, StatusOK)
		go func() {
			inv := peer.recv()
			peer.replyData(inv, blobmsg.Table{{Name: "n", Value: 2}})
			peer.replyStatus(inv, StatusOK)
		}()
		r, err := c.CallID(ctxT(t), objID, "m", nil)
		if n, _ := r.Int("n"); err != nil || n != 2 {
			t.Fatalf("%v %v", r, err)
		}
	})
}

func TestDefaultRequestTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		srv := n.server()
		peer := newRawPeerPipe(t, srv)
		objID := peer.addObject("svc")
		c := dialPipeT(t, n, WithRequestTimeout(50*time.Millisecond))
		start := time.Now()
		_, err := c.CallID(context.Background(), objID, "m", nil)
		if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 5*time.Second {
			t.Fatalf("got %v after %v", err, time.Since(start))
		}
	})
}

func TestConnectionLost(t *testing.T) {
	srv := startServer(t)
	peer := newRawPeer(t, srv)
	objID := peer.addObject("svc")
	c := dialT(t, srv)
	errc := make(chan error, 1)
	go func() {
		_, err := c.CallID(ctxT(t), objID, "m", nil)
		errc <- err
	}()
	peer.recv() // the call reached the object
	srv.Close()
	if err := <-errc; !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("in-flight: %v", err)
	}
	if _, err := c.Lookup(ctxT(t), "svc"); !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("after loss: %v", err)
	}
}

func TestCloseFailsPending(t *testing.T) {
	srv := startServer(t)
	peer := newRawPeer(t, srv)
	objID := peer.addObject("svc")
	c := dialT(t, srv)
	errc := make(chan error, 1)
	go func() {
		_, err := c.CallID(ctxT(t), objID, "m", nil)
		errc <- err
	}()
	peer.recv()
	c.Close()
	if err := <-errc; !errors.Is(err, ErrClosed) {
		t.Fatalf("got %v", err)
	}
}

func TestInflightLimitAndConcurrency(t *testing.T) {
	srv := startServer(t)
	peer := newRawPeer(t, srv)
	objID := peer.addObject("svc")
	c := dialT(t, srv, WithMaxInflight(4))
	const n = 50
	go func() {
		pending := 0
		for range n {
			inv := peer.recv()
			pending++
			args, _ := blobmsg.Unmarshal(inv.attrs[attrData])
			v, _ := args.Int("i")
			peer.replyData(inv, blobmsg.Table{{Name: "i", Value: v}})
			peer.replyStatus(inv, StatusOK)
		}
	}()
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := range n {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			r, err := c.CallID(ctxT(t), objID, "m", map[string]any{"i": i})
			if err != nil {
				errs <- err
				return
			}
			if v, _ := r.Int("i"); v != int64(i) {
				errs <- errors.New("reply routed to the wrong request")
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestInvalidNames(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv)
	ctx := ctxT(t)
	for _, err := range []error{
		func() error { _, err := c.Call(ctx, "", "m", nil); return err }(),
		func() error { _, err := c.Call(ctx, "a", "", nil); return err }(),
		func() error { _, err := c.Call(ctx, "a\x00b", "m", nil); return err }(),
		func() error { _, err := c.CallID(ctx, 1, "", nil); return err }(),
		func() error { _, err := c.Objects(ctx, "a\x00"); return err }(),
	} {
		if !errors.Is(err, ErrInvalidName) {
			t.Fatalf("got %v", err)
		}
	}
	if _, err := c.Call(ctx, "a", "m", map[string]any{"c": make(chan int)}); !errors.Is(err, blobmsg.ErrUnsupportedType) {
		t.Fatalf("got %v", err)
	}
}

func TestStatusStrings(t *testing.T) {
	if StatusNotFound.Error() != "ubus: not found" || Status(99).String() != "status 99" {
		t.Fatal(StatusNotFound.Error(), Status(99).String())
	}
	var err error = StatusTimeout
	if !errors.Is(opError("call", "a", "b", err), StatusTimeout) {
		t.Fatal("errors.Is through Error")
	}
}

func TestProtocolFraming(t *testing.T) {
	m := newMsg(msgInvoke, 7, 0x01020304)
	m.u32(attrObjID, 0x01020304)
	m.str(attrMethod, "ab")
	f, err := m.finish(DefaultMaxMessageSize)
	if err != nil {
		t.Fatal(err)
	}
	want := []byte{
		0, msgInvoke, 0, 7, 1, 2, 3, 4, // header
		0, 0, 0, 20, // container
		attrObjID, 0, 0, 8, 1, 2, 3, 4,
		attrMethod, 0, 0, 7, 'a', 'b', 0, 0,
	}
	if !reflect.DeepEqual(f, want) {
		t.Fatalf("got  %x\nwant %x", f, want)
	}
	if binary.BigEndian.Uint32(f[8:]) != uint32(len(f)-8) {
		t.Fatal("container length")
	}
	a, err := parseAttrs(f[12:])
	if err != nil || a.objID != 0x01020304 || a.method != "ab" || !a.has[attrMethod] {
		t.Fatalf("%+v %v", a, err)
	}
	for _, bad := range [][]byte{
		{attrObjID, 0, 0, 7, 1, 2, 3, 0},
		{attrMethod, 0, 0, 6, 'a', 'b', 0, 0},
		{attrActive, 0, 0, 6, 1, 1, 0, 0},
		{0, 0, 0, 2},
	} {
		if _, err := parseAttrs(bad); !errors.Is(err, ErrProtocol) {
			t.Fatalf("%x: %v", bad, err)
		}
	}
	// Unknown attribute ids are ignored.
	if _, err := parseAttrs([]byte{60, 0, 0, 5, 1, 0, 0, 0}); err != nil {
		t.Fatal(err)
	}
}

func TestLocallyRejectedRequestsDoNotHoldSequenceNumbers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := newPipeNet(t)
		c := dialPipeT(t, n, WithMaxMessageSize(4096))
		ctx := ctxT(t)
		tooLong := strings.Repeat("x", 5000)
		for i := range 0x10000 + 10 {
			if _, err := c.Objects(ctx, tooLong); !errors.Is(err, ErrMessageTooLarge) {
				t.Fatalf("call %d: got %v", i, err)
			}
		}
		s, err := c.session(ctx)
		if err != nil {
			t.Fatal(err)
		}
		s.mu.Lock()
		staleCount := len(s.stale)
		s.mu.Unlock()
		if staleCount != 0 {
			t.Fatalf("%d sequence numbers quarantined", staleCount)
		}
		if _, err := c.Objects(ctx, ""); err != nil {
			t.Fatal(err)
		}
	})
}

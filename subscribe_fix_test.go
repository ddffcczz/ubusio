//go:build unix

package ubusio

import (
	"context"
	"encoding/binary"
	"errors"
	"testing"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
)

// Unsubscribe with a context that has already ended still removes the
// subscription at ubusd, and a later subscription is delivered once.
func TestUnsubscribeEndedContext(t *testing.T) {
	for _, k := range subscribeBoth {
		t.Run(k.name, func(t *testing.T) {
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
	}
}

// Cancelling Unsubscribe ends the wait only.
func TestUnsubscribeCancelledWhileWaiting(t *testing.T) {
	for _, k := range subscribeBoth {
		t.Run(k.name, func(t *testing.T) {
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
			f.obj, err = dialT(t, f.srv).AddObject(ctxT(t), "src", nil)
			if err != nil {
				t.Fatal(err)
			}
			f.subscribers(t, 1)
			f.delivered(t)
		})
	}
}

// ubusd lists a subscriber that subscribed twice twice and sends it the
// notification twice: NotifyWait reports it once, done when both are
// answered.
func TestNotifyWaitDuplicateSubscriber(t *testing.T) {
	srv := startServer(t)
	obj, err := dialT(t, srv).AddObject(ctxT(t), "src", nil)
	if err != nil {
		t.Fatal(err)
	}
	p := newRawPeer(t, srv)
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
}

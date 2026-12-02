package ubusio

import (
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
	"github.com/ddffcczz/ubusio/internal/blob"
)

func collect(ch chan MonitorEvent, match func(MonitorEvent) bool) MonitorEvent {
	timeout := time.After(5 * time.Second)
	for {
		select {
		case ev := <-ch:
			if match(ev) {
				return ev
			}
		case <-timeout:
			panic("monitor event not seen")
		}
	}
}

func TestMonitorReportsTraffic(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	mc := dialT(t, srv)
	other := dialT(t, srv)
	events := make(chan MonitorEvent, 256)
	mon, err := mc.Monitor(ctx, func(ev MonitorEvent) { events <- ev })
	if err != nil {
		t.Fatal(err)
	}
	if err := other.Send(ctx, "mon.test", blobmsg.Table{{Name: "a", Value: int32(7)}}); err != nil {
		t.Fatal(err)
	}
	inv := collect(events, func(ev MonitorEvent) bool {
		return ev.Type == MessageInvoke && !ev.ToClient && ev.Client == other.ID() && ev.Method == "send"
	})
	if inv.ObjectID != systemObjectEvent || inv.Err != nil {
		t.Fatalf("invoke: %+v", inv)
	}
	if id, _ := inv.Data.String("id"); id != "mon.test" {
		t.Fatalf("data: %+v", inv.Data)
	}
	st := collect(events, func(ev MonitorEvent) bool {
		return ev.Type == MessageStatus && ev.ToClient && ev.Client == other.ID()
	})
	if !st.HasStatus || st.Status != StatusOK || st.MsgSeq != inv.MsgSeq {
		t.Fatalf("status: %+v", st)
	}
	if mon.Dropped() != 0 || mon.Missed() != 0 {
		t.Fatalf("dropped %d missed %d", mon.Dropped(), mon.Missed())
	}
}

func TestMonitorPermissionDenied(t *testing.T) {
	srv := startServer(t)
	srv.SetNonRoot(true)
	c := dialT(t, srv)
	_, err := c.Monitor(ctxT(t), func(MonitorEvent) {})
	if !errors.Is(err, StatusPermissionDenied) {
		t.Fatalf("got %v", err)
	}
	// The slot is free again.
	srv.SetNonRoot(false)
	if _, err := c.Monitor(ctxT(t), func(MonitorEvent) {}); err != nil {
		t.Fatal(err)
	}
}

func TestMonitorSingleAndClose(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	mc := dialT(t, srv)
	other := dialT(t, srv)
	var n atomic.Int32
	mon, err := mc.Monitor(ctx, func(MonitorEvent) { n.Add(1) })
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mc.Monitor(ctx, func(MonitorEvent) {}); !errors.Is(err, ErrMonitorActive) {
		t.Fatalf("got %v", err)
	}
	if err := mon.Close(); err != nil || mon.Close() != nil {
		t.Fatal(err)
	}
	// Closed: the daemon stops reporting and nothing reaches the handler.
	other.Send(ctx, "x", nil)
	other.Send(ctx, "x", nil)
	time.Sleep(50 * time.Millisecond)
	before := n.Load()
	other.Send(ctx, "x", nil)
	time.Sleep(50 * time.Millisecond)
	if n.Load() != before {
		t.Fatal("events after Close")
	}
	mon2, err := mc.Monitor(ctx, func(MonitorEvent) {})
	if err != nil {
		t.Fatal(err)
	}
	mon2.Close()
}

func TestMonitorFilters(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	mc := dialT(t, srv)
	other := dialT(t, srv)
	events := make(chan MonitorEvent, 256)
	_, err := mc.Monitor(ctx, func(ev MonitorEvent) { events <- ev },
		MonitorTypes(MessageStatus), MonitorOnly(MonitorToClient), MonitorExcludeSelf())
	if err != nil {
		t.Fatal(err)
	}
	other.Send(ctx, "x", nil)
	collect(events, func(ev MonitorEvent) bool { return ev.Client == other.ID() })
	for done := false; !done; {
		select {
		case ev := <-events:
			if ev.Type != MessageStatus || !ev.ToClient || ev.Client == mc.ID() {
				t.Fatalf("filter let through %+v", ev)
			}
		case <-time.After(100 * time.Millisecond):
			done = true
		}
	}
}

func TestMonitorRestoredAfterReconnect(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	mc := dialT(t, srv, fastBackoff())
	events := make(chan MonitorEvent, 256)
	mon, err := mc.Monitor(ctx, func(ev MonitorEvent) { events <- ev })
	if err != nil {
		t.Fatal(err)
	}
	srv = restart(t, srv)
	other := dialT(t, srv)
	waitFor(t, func() bool { return mc.ID() != 0 && len(mc.RestoreStatus()) == 0 })
	if err := other.Send(ctx, "after", nil); err != nil {
		t.Fatal(err)
	}
	collect(events, func(ev MonitorEvent) bool { return ev.Method == "send" && ev.Client == other.ID() })
	if mon.Missed() != 0 {
		t.Fatalf("missed %d", mon.Missed())
	}
	mon.Close()
}

func TestMonitorMissedAndDropped(t *testing.T) {
	srv := startServer(t)
	ctx := ctxT(t)
	// A tiny daemon queue loses reports: gaps are counted.
	srv.SetTxQueueLimit(400)
	mc := dialT(t, srv)
	other := dialT(t, srv)
	block := make(chan struct{})
	var first atomic.Bool
	mon, err := mc.Monitor(ctx, func(MonitorEvent) {
		if !first.Swap(true) {
			<-block
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer close(block)
	big := strings.Repeat("x", 100)
	for i := 0; i < 400; i++ {
		other.Send(ctx, "flood", blobmsg.Table{{Name: "s", Value: big}})
	}
	waitFor(t, func() bool { return mon.Dropped() > 0 || mon.Missed() > 0 })
	if mon.Dropped() > 0 && mc.Stats().DroppedMonitorMessages != mon.Dropped() {
		t.Fatal("stats mismatch")
	}
}

func TestDecodeMonitorMalformed(t *testing.T) {
	c := &Conn{}
	// Attribute of a message with a bad status length.
	b := newMsg(0, 0, 0)
	b.u8(attrStatus, 1)
	ev := c.decodeMonitor(monitorFrame{data: b.buf[frameHeaderLen:]})
	if ev.Err == nil || ev.Raw == nil {
		t.Fatalf("%+v", ev)
	}
	if _, ok := parseMonitor(header{}, []byte{0, 0, 0, 9, 0, 0, 0, 1}); ok {
		t.Fatal("accepted malformed report")
	}
}

func TestMessageTypeString(t *testing.T) {
	if MessageInvoke.String() != "invoke" || MessageType(77).String() != "type 77" || MessageType(0).String() != "hello" {
		t.Fatal(MessageInvoke.String(), MessageType(77).String())
	}
}

func FuzzMonitorFrame(f *testing.F) {
	f.Add([]byte{0, 0, 0, 8, 0, 0, 0, 1, 0x01, 0, 0, 8, 0, 0, 0, 2})
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, in []byte) {
		c := &Conn{decoder: blobmsg.Decoder{MaxDepth: 8, MaxSize: 1 << 16}}
		if fr, ok := parseMonitor(header{typ: msgMonitor}, in); ok {
			c.decodeMonitor(fr)
		}
	})
}

// Gaps in the sequence of reports are counted, including wrap-around.
func TestMonitorSequenceGaps(t *testing.T) {
	srv := startServer(t)
	mc := dialT(t, srv)
	events := make(chan MonitorEvent, 16)
	mon, err := mc.Monitor(ctxT(t), func(ev MonitorEvent) { events <- ev })
	if err != nil {
		t.Fatal(err)
	}
	mc.mu.Lock()
	s := mc.sess
	mc.mu.Unlock()
	var b []byte
	for _, a := range []struct {
		id uint8
		v  []byte
	}{{monClient, []byte{0, 0, 0, 9}}, {monPeer, []byte{0, 0, 0, 0}}, {monSend, []byte{1}},
		{monType, []byte{0, 0, 0, 3}}, {monData, nil}} {
		b, _ = blob.Append(b, a.id, false, a.v)
	}
	mon.seqMu.Lock()
	mon.lastSeq = 0xfffe
	mon.seqMu.Unlock()
	mc.monitorMessage(s, header{typ: msgMonitor, seq: 0xffff}, b) // in order
	mc.monitorMessage(s, header{typ: msgMonitor, seq: 3}, b)      // 0, 1, 2 lost
	if mon.Missed() != 3 {
		t.Fatalf("missed %d", mon.Missed())
	}
	for i := 0; i < 2; i++ {
		// The first report may be the daemon's reply to the registration.
		if ev := collect(events, func(ev MonitorEvent) bool { return ev.Client == 9 }); ev.Type != MessagePing || !ev.ToClient {
			t.Fatalf("%+v", ev)
		}
	}
}

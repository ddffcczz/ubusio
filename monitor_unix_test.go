//go:build unix

package ubusio

import (
	"errors"
	"net"
	"strings"
	"testing"
	"time"
)

// A monitor report bigger than a lowered message limit is accepted only
// while a monitor is registered on the session; otherwise it is a
// protocol violation like any oversized message.
func TestBigMonitorFrameNeedsAMonitor(t *testing.T) {
	path := evilServer(t, func(nc *net.UnixConn) {
		var hb [frameHeaderLen]byte
		if _, _, err := readFrame(nc, hb[:], 1<<20); err != nil {
			return
		}
		nc.Write(frameOf(msgMonitor, 1, 0, func(m *msgBuilder) { m.str(attrData, strings.Repeat("x", 200<<10)) }))
		readFrame(nc, hb[:], 1<<20)
	})
	c, err := Dial(ctxT(t), WithSocketPath(path), WithMaxMessageSize(4096))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx := ctxT(t)
	start := time.Now()
	if _, err := c.CallID(ctx, 5, "m", nil); !errors.Is(err, ErrConnectionLost) {
		t.Fatalf("got %v after %v", err, time.Since(start))
	}
}

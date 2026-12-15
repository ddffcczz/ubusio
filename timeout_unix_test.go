//go:build unix

package ubusio

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
)

// A done context interrupts a write the daemon does not read.
func TestContextInterruptsWrite(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv, WithWriteTimeout(0))
	resume := srv.PauseRead()
	defer resume()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	res := make(chan error, 1)
	big := blobmsg.Table{{Name: "s", Value: strings.Repeat("x", 900<<10)}}
	go func() {
		var err error
		for err == nil {
			err = c.Send(ctx, "big", big)
		}
		res <- err
	}()
	time.Sleep(200 * time.Millisecond)
	cancel()
	select {
	case <-res:
	case <-time.After(quick):
		t.Fatal("write not interrupted")
	}
}

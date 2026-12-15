//go:build unix

package ubusio

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
)

// A write that has to wait ends at the default timeout, as does the wait
// for the write lock behind it.
func TestDefaultTimeoutBlockedWrite(t *testing.T) {
	srv := startServer(t)
	c := dialT(t, srv, WithRequestTimeout(testTimeout), WithWriteTimeout(0))
	resume := srv.PauseRead()
	defer resume()
	big := blobmsg.Table{{Name: "s", Value: strings.Repeat("x", 900<<10)}}
	send := func() error {
		var err error
		for err == nil {
			err = c.Send(context.Background(), "big", big)
		}
		return err
	}
	res := make(chan error, 2)
	go func() { res <- send() }()
	go func() { res <- send() }()
	for range 2 {
		err := recvErr(t, res, "blocked send")
		// Part of a frame on the wire loses the session.
		if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, ErrConnectionLost) {
			t.Errorf("got %v", err)
		}
	}
}

// A write that had to wait leaves no deadline behind for later writes.
func TestWriteAfterBlockedWrite(t *testing.T) {
	srv := startServer(t)
	// The deadlines leave room for a slow run with the race detector.
	c := dialT(t, srv, WithWriteTimeout(4*time.Second))
	resume := srv.PauseRead()
	big := blobmsg.Table{{Name: "s", Value: strings.Repeat("x", 900<<10)}}
	res := make(chan error, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	go func() {
		var err error
		// More than the socket buffers hold.
		for i := 0; i < 4 && err == nil; i++ {
			err = c.Send(ctx, "big", big)
		}
		res <- err
	}()
	time.Sleep(200 * time.Millisecond)
	if len(res) != 0 {
		t.Fatal("the writes did not have to wait")
	}
	resume()
	if err := recvErr(t, res, "sends"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(4500 * time.Millisecond) // past both deadlines of those writes
	for range 3 {
		if err := c.Send(context.Background(), "small", nil); err != nil {
			t.Fatal(err)
		}
	}
}

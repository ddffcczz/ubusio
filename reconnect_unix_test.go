//go:build unix

package ubusio

import (
	"testing"
	"time"
)

// A session lost while Dial still holds the reconnector's token is
// reconnected without waiting for a request.
func TestLossDuringDialReconnects(t *testing.T) {
	srv := startServer(t)
	hooks := withHooks(testHooks{dialed: func(c *Conn) {
		s := c.sessionNow()
		s.nc.Close()
		<-s.readerDone
	}})
	c, err := Dial(ctxT(t), WithSocketPath(srv.Path()), hooks,
		WithReconnect(ExponentialBackoff(time.Millisecond, time.Millisecond)))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	waitFor(t, func() bool {
		s, _ := c.liveSession()
		return s != nil
	})
}

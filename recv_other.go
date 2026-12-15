//go:build !linux

package ubusio

import (
	"net"
	"os"
	"sync/atomic"
)

// Other systems do not promise where a receive that returns a descriptor
// ends (see bufferedSource), so messages are read one at a time.
func newFrameSource(nc net.Conn) frameSource {
	uc, isUnix := nc.(*net.UnixConn)
	if !isUnix {
		return &plainSource{r: nc}
	}
	return &directSource{nc: uc, oob: newOOB()}
}

// directSource reads exactly one message at a time from the socket.
type directSource struct {
	nc  *net.UnixConn
	hdr [frameHeaderLen]byte
	oob []byte
}

func (d *directSource) next(maxSize int, bigMonitor *atomic.Bool) (header, []byte, *os.File, bool, error) {
	return readFrameConn(d.nc, d.hdr[:], d.oob, maxSize, bigMonitor)
}

func (*directSource) ready() bool { return false }

func (*directSource) close() {}

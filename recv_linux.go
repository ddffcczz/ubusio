package ubusio

import (
	"net"
	"os"
)

func newFrameSource(nc *net.UnixConn) frameSource {
	oob := newOOB()
	return &bufferedSource{
		recv: func(p []byte) (int, *os.File, bool, error) { return recvFD(nc, p, oob) },
		rest: nc,
	}
}

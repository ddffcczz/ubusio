package ubusio

import (
	"net"
	"os"
)

func newFrameSource(nc net.Conn) frameSource {
	uc, isUnix := nc.(*net.UnixConn)
	if !isUnix {
		return &plainSource{r: nc}
	}
	oob := newOOB()
	return &bufferedSource{
		recv: func(p []byte) (int, *os.File, bool, error) { return recvFD(uc, p, oob) },
		rest: nc,
	}
}

//go:build !unix

package ubusio

import (
	"net"
	"os"
	"sync/atomic"
)

// File descriptor passing needs SCM_RIGHTS; on other platforms the
// descriptors a peer sends are not received (the kernel never delivers
// them) and sending one fails with ErrFDUnsupported.
func newOOB() []byte { return nil }

func readFrameConn(nc *net.UnixConn, hdrBuf, _ []byte, maxSize int, bigMonitor *atomic.Bool) (header, []byte, *os.File, bool, error) {
	h, body, err := readPlainFrame(nc, hdrBuf, maxSize, bigMonitor)
	return h, body, nil, false, err
}

func writeWithFD(net.Conn, []byte, *os.File) (int, error) { return 0, ErrFDUnsupported }

func dupFile(*os.File) (*os.File, error) { return nil, ErrFDUnsupported }

func checkFD(*os.File) error { return ErrFDUnsupported }

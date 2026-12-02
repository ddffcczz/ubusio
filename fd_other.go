//go:build !unix

package ubusio

import (
	"net"
	"os"
)

// File descriptor passing needs SCM_RIGHTS; on other platforms the
// descriptors a peer sends are not received (the kernel never delivers
// them) and sending one fails with ErrFDUnsupported.
func newOOB() []byte { return nil }

func readFrameConn(nc *net.UnixConn, hdrBuf, _ []byte, maxSize int) (header, []byte, *os.File, bool, error) {
	h, body, err := readFrame(nc, hdrBuf, maxSize)
	return h, body, nil, false, err
}

func writeWithFD(*net.UnixConn, []byte, *os.File) (int, error) { return 0, ErrFDUnsupported }

func dupFile(*os.File) (*os.File, error) { return nil, ErrFDUnsupported }

func checkFD(*os.File) error { return ErrFDUnsupported }

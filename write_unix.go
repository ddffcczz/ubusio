//go:build unix

package ubusio

import (
	"net"
	"syscall"
)

// tryWriter writes to a socket without waiting. It is used under the
// session's write lock only, and reuses its state so that a write does
// not allocate.
type tryWriter struct {
	rc   syscall.RawConn
	fn   func(uintptr) bool
	p    []byte
	n    int
	werr error
}

func (w *tryWriter) init(nc *net.UnixConn) {
	if nc == nil {
		return // tests make sessions without a socket
	}
	if rc, err := nc.SyscallConn(); err == nil {
		w.rc = rc
		w.fn = w.step
	}
}

// write writes as much of p as the socket takes at once, possibly
// nothing. The error is nil if the rest can be written by waiting.
func (w *tryWriter) write(p []byte) (int, error) {
	if w.rc == nil {
		return 0, nil
	}
	w.p, w.n, w.werr = p, 0, nil
	err := w.rc.Write(w.fn)
	w.p = nil
	if err == nil {
		err = w.werr
	}
	return w.n, err
}

func (w *tryWriter) step(fd uintptr) bool {
	for {
		n, err := syscall.Write(int(fd), w.p)
		switch err {
		case syscall.EINTR:
			continue
		case syscall.EAGAIN:
			err = nil
		}
		w.n, w.werr = max(n, 0), err
		return true // never wait here
	}
}

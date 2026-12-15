//go:build unix

package ubusio

import (
	"errors"
	"io"
	"net"
	"os"
	"sync/atomic"
	"syscall"
)

// maxRecvFDs is how many descriptors one read can receive. ubus passes
// at most one per message (SCM_RIGHTS, attached to the first bytes); a
// peer sending more gets the extra ones closed here. The buffer is
// larger than needed because some kernels (macOS) do not close the
// descriptors that do not fit a too small control buffer.
const maxRecvFDs = 32

func newOOB() []byte { return make([]byte, syscall.CmsgSpace(4*maxRecvFDs)) }

// readFrameConn reads one message from nc, also returning the file
// descriptor that came with it, if any. The descriptor arrives with the
// first bytes of the message, so only the header read uses recvmsg; the
// body is read as before.
//
// lost is set when ancillary data arrived that could not be received
// (truncated or malformed control data); a descriptor may have been sent
// that the caller never sees.
func readFrameConn(nc *net.UnixConn, hdrBuf, oob []byte, maxSize int, bigMonitor *atomic.Bool) (h header, body []byte, fd *os.File, lost bool, err error) {
	fd, lost, err = readHeaderFD(nc, hdrBuf[:frameHeaderLen], oob)
	if err != nil {
		return header{}, nil, nil, false, err
	}
	h, body, err = finishFrame(nc, hdrBuf, maxSize, bigMonitor)
	if err != nil {
		if fd != nil {
			fd.Close()
		}
		return h, nil, nil, false, err
	}
	return h, body, fd, lost, nil
}

// readHeaderFD fills hb. The header may arrive in pieces; the descriptor
// comes with the first piece.
func readHeaderFD(nc *net.UnixConn, hb, oob []byte) (fd *os.File, lost bool, _ error) {
	n := 0
	for n < len(hb) {
		m, f, l, err := recvFD(nc, hb[n:], oob)
		lost = lost || l
		if f != nil {
			if fd == nil {
				fd = f
			} else {
				f.Close()
			}
		}
		n += m
		if err != nil {
			if fd != nil {
				fd.Close()
			}
			if err == io.EOF && n > 0 {
				err = io.ErrUnexpectedEOF
			}
			return nil, false, err
		}
	}
	return fd, lost, nil
}

// recvFD receives once from nc, taking ownership of the descriptors that
// came with the data: the first is returned, also with an error. The end
// of the stream is io.EOF.
func recvFD(nc *net.UnixConn, p, oob []byte) (n int, fd *os.File, lost bool, err error) {
	n, oobn, flags, _, err := nc.ReadMsgUnix(p, oob)
	lost = flags&syscall.MSG_CTRUNC != 0
	if oobn > 0 {
		f, ok := receivedFile(oob[:oobn])
		if !ok {
			lost = true
		}
		fd = f
	}
	n = max(n, 0)
	if err == nil && n == 0 || errors.Is(err, io.EOF) {
		err = io.EOF // net wraps it in a *net.OpError
	}
	return n, fd, lost, err
}

// receivedFile takes ownership of the descriptors in oob and returns the
// first one; further ones are closed.
// ok is false when the control data is malformed: descriptors in it, if
// any, cannot be reached.
func receivedFile(oob []byte) (first *os.File, ok bool) {
	msgs, err := syscall.ParseSocketControlMessage(oob)
	if err != nil {
		return nil, false
	}
	for i := range msgs {
		fds, err := syscall.ParseUnixRights(&msgs[i])
		if err != nil {
			continue
		}
		for _, fd := range fds {
			syscall.CloseOnExec(fd)
			f := os.NewFile(uintptr(fd), "ubus-fd")
			if first == nil {
				first = f
			} else {
				f.Close()
			}
		}
	}
	return first, true
}

// writeWithFD writes frame with f attached to its first bytes. When the
// socket accepts only part of the frame at once, the rest follows
// without the descriptor, which is how libubus and ubusd do it. A
// closed f fails with ErrInvalidFD before anything is written.
func writeWithFD(conn net.Conn, frame []byte, f *os.File) (int, error) {
	nc, isUnix := conn.(*net.UnixConn)
	if !isUnix {
		return 0, ErrFDUnsupported
	}
	rc, err := f.SyscallConn()
	if err != nil {
		return 0, ErrInvalidFD
	}
	var n int
	var werr error
	cerr := rc.Control(func(fd uintptr) {
		n, _, werr = nc.WriteMsgUnix(frame, syscall.UnixRights(int(fd)), nil)
		if werr == nil && n < len(frame) {
			var m int
			m, werr = nc.Write(frame[n:])
			n += m
		}
	})
	if cerr != nil {
		return 0, ErrInvalidFD
	}
	return n, werr
}

// dupFile returns an independent descriptor for f (close-on-exec).
func dupFile(f *os.File) (*os.File, error) {
	rc, err := f.SyscallConn()
	if err != nil {
		return nil, ErrInvalidFD
	}
	nfd := -1
	var derr error
	cerr := rc.Control(func(fd uintptr) {
		syscall.ForkLock.RLock()
		defer syscall.ForkLock.RUnlock()
		nfd, derr = syscall.Dup(int(fd))
		if derr == nil {
			syscall.CloseOnExec(nfd)
		}
	})
	if cerr != nil {
		return nil, ErrInvalidFD
	}
	if derr != nil {
		return nil, derr
	}
	return os.NewFile(uintptr(nfd), "ubus-fd"), nil
}

// checkFD reports whether f can be sent.
func checkFD(f *os.File) error {
	rc, err := f.SyscallConn()
	if err != nil {
		return ErrInvalidFD
	}
	if rc.Control(func(uintptr) {}) != nil {
		return ErrInvalidFD
	}
	return nil
}

//go:build unix

package ubusio

import (
	"io"
	"net"
	"os"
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
func readFrameConn(nc *net.UnixConn, hdrBuf, oob []byte, maxSize int) (header, []byte, *os.File, error) {
	fd, err := readHeaderFD(nc, hdrBuf[:frameHeaderLen], oob)
	if err != nil {
		return header{}, nil, nil, err
	}
	h, body, err := finishFrame(nc, hdrBuf, maxSize)
	if err != nil {
		if fd != nil {
			fd.Close()
		}
		return h, nil, nil, err
	}
	return h, body, fd, nil
}

// readHeaderFD fills hb. The header may arrive in pieces; the descriptor
// comes with the first piece.
func readHeaderFD(nc *net.UnixConn, hb, oob []byte) (*os.File, error) {
	var fd *os.File
	n := 0
	for n < len(hb) {
		m, oobn, _, _, err := nc.ReadMsgUnix(hb[n:], oob)
		if oobn > 0 {
			if f := receivedFile(oob[:oobn]); f != nil {
				if fd == nil {
					fd = f
				} else {
					f.Close()
				}
			}
		}
		n += m
		if err == nil && m == 0 {
			err = io.EOF
		}
		if err != nil {
			if fd != nil {
				fd.Close()
			}
			if err == io.EOF && n > 0 {
				err = io.ErrUnexpectedEOF
			}
			return nil, err
		}
	}
	return fd, nil
}

// receivedFile takes ownership of the descriptors in oob and returns the
// first one; further ones are closed.
func receivedFile(oob []byte) *os.File {
	msgs, err := syscall.ParseSocketControlMessage(oob)
	if err != nil {
		return nil
	}
	var first *os.File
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
	return first
}

// writeWithFD writes frame with f attached to its first bytes. When the
// socket accepts only part of the frame at once, the rest follows
// without the descriptor, which is how libubus and ubusd do it. A
// closed f fails with ErrInvalidFD before anything is written.
func writeWithFD(nc *net.UnixConn, frame []byte, f *os.File) (int, error) {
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

//go:build unix

package fakeubusd

import (
	"io"
	"net"
	"os"
	"syscall"
)

// write sends one frame, with its descriptor on the first sendmsg.
func (c *client) write(it txItem) error {
	if it.fd == nil {
		_, err := c.nc.Write(it.f)
		return err
	}
	defer it.fd.Close()
	uc, isUnix := c.nc.(*net.UnixConn)
	if !isUnix {
		_, err := c.nc.Write(it.f)
		return err
	}
	n, _, err := uc.WriteMsgUnix(it.f, syscall.UnixRights(int(it.fd.Fd())), nil)
	if err == nil && n < len(it.f) {
		_, err = uc.Write(it.f[n:])
	}
	return err
}

// readHeader reads the message header and the descriptor that came with
// it, if any (SCM_RIGHTS, attached to the first bytes).
func (c *client) readHeader(hdr []byte) (*os.File, error) {
	uc, isUnix := c.nc.(*net.UnixConn)
	if !isUnix {
		_, err := io.ReadFull(c.nc, hdr)
		return nil, err
	}
	oob := make([]byte, syscall.CmsgSpace(4))
	var fd *os.File
	for n := 0; n < len(hdr); {
		m, oobn, _, _, err := uc.ReadMsgUnix(hdr[n:], oob)
		if oobn > 0 {
			if msgs, perr := syscall.ParseSocketControlMessage(oob[:oobn]); perr == nil {
				for i := range msgs {
					fds, _ := syscall.ParseUnixRights(&msgs[i])
					for _, v := range fds {
						f := os.NewFile(uintptr(v), "fake-fd")
						if fd == nil {
							fd = f
						} else {
							f.Close()
						}
					}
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
			return nil, err
		}
	}
	return fd, nil
}

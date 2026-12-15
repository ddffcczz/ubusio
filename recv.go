package ubusio

import (
	"io"
	"net"
	"os"
	"sync/atomic"

	"github.com/ddffcczz/ubusio/internal/blob"
)

// frameSource reads the messages of one session.
type frameSource interface {
	// next returns the next message and the descriptor that came with
	// it; the results are those of readFrameConn.
	next(maxSize int, bigMonitor *atomic.Bool) (header, []byte, *os.File, bool, error)
	// ready reports whether next will return without waiting for the
	// socket.
	ready() bool
	// close releases what was received but not returned. A source that
	// dropped received data returns only errors afterwards.
	close()
}

// plainSource reads messages from a stream that cannot carry descriptors.
type plainSource struct {
	r   io.Reader
	hdr [frameHeaderLen]byte
}

func (p *plainSource) next(maxSize int, bigMonitor *atomic.Bool) (header, []byte, *os.File, bool, error) {
	h, body, err := readPlainFrame(p.r, p.hdr[:], maxSize, bigMonitor)
	return h, body, nil, false, err
}

func (*plainSource) ready() bool { return false }

func (*plainSource) close() {}

// readPlainFrame reads one message from r, which never delivers a
// descriptor.
func readPlainFrame(r io.Reader, hdrBuf []byte, maxSize int, bigMonitor *atomic.Bool) (header, []byte, error) {
	if _, err := io.ReadFull(r, hdrBuf[:frameHeaderLen]); err != nil {
		return header{}, nil, err
	}
	return finishFrame(r, hdrBuf, maxSize, bigMonitor)
}

// recvBufferSize is how much one receive of a buffered source can take.
const recvBufferSize = 4096

// ancillary is what came with a receive besides data, for the message
// that starts at offset at of the buffer.
type ancillary struct {
	at   int
	fd   *os.File
	lost bool
}

// bufferedSource takes as many messages as one receive returns. Messages
// longer than the buffer are completed by reading exactly their rest.
//
// It relies on how Linux delivers SCM_RIGHTS on a stream socket: a
// receive may return earlier data together with the data a descriptor
// was sent with, but nothing sent after it. ubusd sends each message
// with its own sendmsg and attaches the descriptor to its first bytes, so
// the descriptor belongs to the last message that starts in the buffer.
type bufferedSource struct {
	// recv receives once, with ancillary data. It returns n > 0 or an
	// error.
	recv func(p []byte) (n int, fd *os.File, lost bool, err error)
	// rest reads the remainder of a long message.
	rest   io.Reader
	hdr    [frameHeaderLen]byte
	buf    [recvBufferSize]byte
	r, w   int // unconsumed data is buf[r:w]
	anc    []ancillary
	closed bool
}

func (b *bufferedSource) next(maxSize int, bigMonitor *atomic.Bool) (header, []byte, *os.File, bool, error) {
	if b.closed {
		return header{}, nil, nil, false, net.ErrClosed
	}
	for b.w-b.r < frameHeaderLen {
		if err := b.fill(); err != nil {
			if err == io.EOF && b.w > b.r {
				err = io.ErrUnexpectedEOF
			}
			return header{}, nil, nil, false, err
		}
	}
	var fd *os.File
	var lost bool
	if len(b.anc) > 0 && b.anc[0].at == b.r {
		fd, lost = b.anc[0].fd, b.anc[0].lost
		b.anc = append(b.anc[:0], b.anc[1:]...)
	}
	copy(b.hdr[:], b.buf[b.r:])
	b.r += frameHeaderLen
	h, body, err := finishFrame(b, b.hdr[:], maxSize, bigMonitor)
	if err != nil {
		if fd != nil {
			fd.Close()
		}
		return h, nil, nil, false, err
	}
	return h, body, fd, lost, nil
}

// Read supplies the body of the current message: what is buffered first,
// then from the socket, never more than asked for.
func (b *bufferedSource) Read(p []byte) (int, error) {
	if b.r < b.w {
		n := copy(p, b.buf[b.r:b.w])
		b.r += n
		return n, nil
	}
	return b.rest.Read(p)
}

// fill receives once. It is called only with less than a header
// buffered, so that b.r is the start of a message.
func (b *bufferedSource) fill() error {
	if b.r > 0 {
		b.w = copy(b.buf[:], b.buf[b.r:b.w])
		for i := range b.anc {
			b.anc[i].at -= b.r
		}
		b.r = 0
	}
	n, fd, lost, err := b.recv(b.buf[b.w:])
	b.w += n
	if err != nil {
		if fd != nil {
			fd.Close()
		}
		return err
	}
	if fd != nil || lost {
		b.attach(b.lastStart(), fd, lost)
	}
	return nil
}

// lastStart is the offset of the last message that starts in the
// buffer. A message whose length cannot be told yet, or is invalid, is
// the last one.
func (b *bufferedSource) lastStart() int {
	at := b.r
	for b.w-at >= frameHeaderLen {
		_, _, n := blob.ParseHeader(b.buf[at+msgHeaderLen:])
		if n < blob.HeaderLen || n >= b.w-at-msgHeaderLen {
			break
		}
		at += msgHeaderLen + n
	}
	return at
}

// attach records ancillary data of the message at offset at. A message
// keeps one descriptor; further ones are closed.
func (b *bufferedSource) attach(at int, fd *os.File, lost bool) {
	if k := len(b.anc); k > 0 && b.anc[k-1].at == at {
		a := &b.anc[k-1]
		a.lost = a.lost || lost
		if a.fd == nil {
			a.fd = fd
		} else if fd != nil {
			fd.Close()
		}
		return
	}
	b.anc = append(b.anc, ancillary{at: at, fd: fd, lost: lost})
}

func (b *bufferedSource) ready() bool {
	have := b.w - b.r
	if have < frameHeaderLen {
		return false
	}
	_, _, n := blob.ParseHeader(b.buf[b.r+msgHeaderLen:])
	// An invalid length is reported without further reading.
	return n < blob.HeaderLen || have >= msgHeaderLen+n
}

func (b *bufferedSource) close() {
	for _, a := range b.anc {
		if a.fd != nil {
			a.fd.Close()
		}
	}
	b.anc = nil
	b.r, b.w = 0, 0
	b.closed = true
}

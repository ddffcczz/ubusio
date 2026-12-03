package ubusio

import (
	"context"
	"errors"
	"os"
	"sync"

	"github.com/ddffcczz/ubusio/blobmsg"
)

// Errors of file descriptor passing.
var (
	// ErrInvalidFD is returned for a nil-equivalent or closed *os.File
	// passed as a descriptor to send. Nothing was sent.
	ErrInvalidFD = errors.New("ubusio: invalid file descriptor")
	// ErrFDLost is returned by CallFD and CallIDFD, together with the
	// reply and without a file, when the final status arrived with ancillary data that could
	// not be received: the method may have sent a descriptor that is
	// lost. The call itself succeeded.
	ErrFDLost = errors.New("ubusio: a file descriptor sent with the reply was lost")
	// ErrFDUnsupported is returned on platforms without SCM_RIGHTS.
	ErrFDUnsupported = errors.New("ubusio: file descriptor passing is not supported on this platform")
)

// fdTracker owns the descriptors received from ubusd until they reach
// their consumer, so that none stays open when a message is dropped, a
// queued handler never runs or the connection is closed.
type fdTracker struct {
	mu     sync.Mutex
	closed bool
	files  map[*os.File]struct{}
}

func (t *fdTracker) track(f *os.File) {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		f.Close()
		return
	}
	if t.files == nil {
		t.files = make(map[*os.File]struct{})
	}
	t.files[f] = struct{}{}
	t.mu.Unlock()
}

// release hands f over to its consumer. It reports false if the tracker
// no longer owns f: closeAll has closed it.
func (t *fdTracker) release(f *os.File) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	_, ok := t.files[f]
	delete(t.files, f)
	return ok
}

// drop closes a tracked descriptor nobody will use.
func (t *fdTracker) drop(f *os.File) {
	t.release(f)
	f.Close()
}

// closeAll closes everything still tracked; descriptors tracked later
// are closed at once.
func (t *fdTracker) closeAll() {
	t.mu.Lock()
	t.closed = true
	files := t.files
	t.files = nil
	t.mu.Unlock()
	for f := range files {
		f.Close()
	}
}

// dropFD closes the descriptor of a message that is not delivered.
func (c *Conn) dropFD(m *message) {
	if m.fd != nil {
		c.fds.drop(m.fd)
		m.fd = nil
	}
}

// fdExchange carries the descriptors of one call.
type fdExchange struct {
	send *os.File // sent with the INVOKE
	recv *os.File // received with the final STATUS
	lost bool     // the final STATUS lost ancillary data
}

// CallFD is Call with file descriptors: it sends fd (if not nil) with
// the request and returns the descriptor that the method attached to its
// final status (nil if it sent none). The returned file belongs to the
// caller, who must close it. The library does not take ownership of fd:
// the kernel duplicates it, and the caller may close it once CallFD
// returns. A descriptor is returned only for a successful call.
//
// ubus passes one descriptor per message, and only with the request and
// the final status; data replies cannot carry one. Descriptors need a
// platform with SCM_RIGHTS (ErrFDUnsupported otherwise). Descriptors
// are not counted in the memory budget.
//
// The received file is untrusted input from another process: it may be
// a FIFO or socket that blocks on read or write, a directory, a device
// or an O_PATH descriptor. Check it with Stat, use deadlines (SetDeadline
// works on pipes and sockets) and never use it as the directory of an
// *at call. If the final status came with ancillary data that could not
// be received, the reply is returned with ErrFDLost and no file (one that
// did arrive is closed).
func (c *Conn) CallFD(ctx context.Context, path, method string, args any, fd *os.File) (blobmsg.Table, *os.File, error) {
	var one singleReply
	fdx := &fdExchange{send: fd}
	err := c.callEach(ctx, path, method, args, true, one.add, fdx)
	t, err := one.result(err)
	recv, err := fdx.result(err)
	return t, recv, err
}

// CallIDFD is CallFD for an object id, like CallID.
func (c *Conn) CallIDFD(ctx context.Context, id uint32, method string, args any, fd *os.File) (blobmsg.Table, *os.File, error) {
	var one singleReply
	fdx := &fdExchange{send: fd}
	err := c.callIDEach(ctx, id, method, args, true, one.add, fdx)
	t, err := one.result(err)
	recv, err := fdx.result(err)
	return t, recv, err
}

// TakeFD returns the file descriptor the caller sent with the request,
// or nil if there was none or it was already taken. The caller of
// TakeFD owns the file and must close it. The file comes from an
// untrusted process: it may be a FIFO or socket that blocks, a
// directory, a device or an O_PATH descriptor. Stat it before use, use
// deadlines and never treat it as a directory for *at calls. A descriptor that the handler
// does not take is closed when the handler returns, also when it
// deferred the request: take it before returning.
func (r *Request) TakeFD() *os.File {
	r.mu.Lock()
	f := r.fd
	r.fd = nil
	r.mu.Unlock()
	if f != nil && !r.sess.c.fds.release(f) {
		return nil // closed with the connection
	}
	return f
}

// closeCallerFD closes the caller's descriptor if the handler did not
// take it.
func (r *Request) closeCallerFD() {
	r.mu.Lock()
	f := r.fd
	r.fd = nil
	r.mu.Unlock()
	if f != nil {
		r.sess.c.fds.drop(f)
	}
}

// SetReplyFD attaches f to the final status of the request (Complete or
// the implicit completion after the handler returns); a later call
// replaces it, nil removes it. The library sends a duplicate and closes
// it after sending, so the caller keeps ownership of f and may close it
// right away. Data replies cannot carry descriptors. It is a no-op for
// notifications (NoReply) and fails with ErrAlreadyCompleted after
// completion.
func (r *Request) SetReplyFD(f *os.File) error {
	if r.NoReply {
		return nil
	}
	var dup *os.File
	if f != nil {
		var err error
		if dup, err = dupFile(f); err != nil {
			return err
		}
		r.sess.c.fds.track(dup)
	}
	r.mu.Lock()
	if r.done {
		r.mu.Unlock()
		if dup != nil {
			r.sess.c.fds.drop(dup)
		}
		return ErrAlreadyCompleted
	}
	old := r.replyFD
	r.replyFD = dup
	r.mu.Unlock()
	if old != nil {
		r.sess.c.fds.drop(old)
	}
	return nil
}

func (x *fdExchange) sendFile() *os.File {
	if x == nil {
		return nil
	}
	return x.send
}

// result is the descriptor and error of a finished call. When ancillary
// data of the final status was lost, a descriptor that did arrive cannot
// be trusted to be the intended one: it is closed.
func (x *fdExchange) result(err error) (*os.File, error) {
	if err == nil && x.lost {
		err = ErrFDLost
	}
	if err != nil {
		if x.recv != nil {
			x.recv.Close()
			x.recv = nil
		}
		return nil, err
	}
	return x.recv, nil
}

// check validates the descriptor to send before anything is done.
func (x *fdExchange) check() error {
	if x == nil || x.send == nil {
		return nil
	}
	return checkFD(x.send)
}

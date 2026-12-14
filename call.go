package ubusio

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
)

// ErrMultipleReplies is returned by Call and CallID when the method sent
// more than one data reply; use CallMany or CallEach for such methods.
// The call itself was executed.
var ErrMultipleReplies = errors.New("ubusio: method sent more than one reply")

// Call invokes method on the object at path and returns its data reply,
// or nil if the method replied with a status only. A method that sends
// several data replies makes Call fail with ErrMultipleReplies as soon as
// the second one arrives (never silently picking one, and without
// buffering the rest). args is encoded with blobmsg.Marshal: nil, a
// blobmsg.Table, a map with string keys or a struct.
//
// path may end in '*' if it matches exactly one object (see Lookup).
// Object ids are cached per exact path (see WithLookupCache). When ubusd
// reports a cached id as unknown, the path is looked up again and the
// call is sent once more; this is safe because the first attempt never
// reached a handler.
func (c *Conn) Call(ctx context.Context, path, method string, args any) (blobmsg.Table, error) {
	var one singleReply
	err := c.callEach(ctx, path, method, args, true, one.add, nil)
	return one.result(err)
}

// CallMany invokes method on the object at path and returns all its data
// replies in order. The number and total size of replies are limited
// (see WithReplyLimits); beyond that the call fails with
// ErrTooManyReplies. On error, the replies received so far are returned
// with it.
func (c *Conn) CallMany(ctx context.Context, path, method string, args any) ([]blobmsg.Table, error) {
	k := c.newCollector()
	err := c.callEach(ctx, path, method, args, false, k.add, nil)
	return k.replies, err
}

// CallInto invokes method like Call and decodes the single data reply
// into out with blobmsg.Decode and strict options. A status-only reply
// leaves out unchanged.
func (c *Conn) CallInto(ctx context.Context, path, method string, args, out any) error {
	t, err := c.Call(ctx, path, method, args)
	if err != nil || t == nil {
		return err
	}
	return opError("call", path, method, blobmsg.Decode(t, out, blobmsg.MapOptions{}))
}

// singleReply keeps the only expected reply.
type singleReply struct {
	t blobmsg.Table
	n int
}

func (r *singleReply) add(t blobmsg.Table, _ int) error {
	r.n++
	if r.n > 1 {
		return ErrMultipleReplies
	}
	r.t = t
	return nil
}

func (r *singleReply) result(err error) (blobmsg.Table, error) {
	if err != nil {
		return nil, err
	}
	return r.t, nil
}

// collector accumulates replies within the configured limits.
type collector struct {
	replies  []blobmsg.Table
	bytes    int
	maxCount int
	maxBytes int
}

func (c *Conn) newCollector() *collector {
	return &collector{maxCount: c.opts.maxReplies, maxBytes: c.opts.maxReplyBytes}
}

func (k *collector) add(t blobmsg.Table, size int) error {
	if len(k.replies) >= k.maxCount || k.bytes+size > k.maxBytes {
		return ErrTooManyReplies
	}
	k.replies = append(k.replies, t)
	k.bytes += size
	return nil
}

// CallEach invokes method on the object at path and calls fn for every
// data reply as it arrives, in order. Methods may send any number of
// data replies before their final status. If fn returns an error, the
// remaining replies are discarded and that error is returned.
func (c *Conn) CallEach(ctx context.Context, path, method string, args any, fn func(blobmsg.Table) error) error {
	return c.callEach(ctx, path, method, args, false, func(t blobmsg.Table, _ int) error { return fn(t) }, nil)
}

func (c *Conn) callEach(ctx context.Context, path, method string, args any, single bool, fn func(blobmsg.Table, int) error, fdx *fdExchange) error {
	if !validName(path) || !validName(method) {
		return opError("call", path, method, ErrInvalidName)
	}
	data, err := blobmsg.Marshal(args)
	if err != nil {
		return opError("call", path, method, err)
	}
	if err := fdx.check(); err != nil {
		return opError("call", path, method, err)
	}
	done, err := c.admit(ctx)
	if err != nil {
		return opError("call", path, method, err)
	}
	defer done()
	// One default timeout covers the lookup and the invocation.
	until := c.defaultUntil(ctx)
	// An object id is valid only on the session it was looked up on: the
	// lookup and the invocation use one session, and if it ends between
	// them the call fails with the session's error.
	s, err := c.sessionUntil(ctx, until)
	if err != nil {
		return opError("call", path, method, err)
	}

	id, cached := c.cacheGet(path, s)
	if strings.HasSuffix(path, "*") {
		cached = false
	}
	if !cached {
		if id, err = c.lookupID(ctx, until, s, path); err != nil {
			return err
		}
	}
	if h := c.opts.hooks.afterLookup; h != nil {
		h()
	}
	fromDaemon, err := c.invoke(ctx, until, s, id, method, data, single, fn, fdx)
	if cached && fromDaemon && errors.Is(err, StatusNotFound) {
		c.cacheDrop(path, s, id)
		if id, err = c.lookupID(ctx, until, s, path); err != nil {
			return err
		}
		_, err = c.invoke(ctx, until, s, id, method, data, single, fn, fdx)
	}
	return opError("call", path, method, err)
}

// CallID invokes method on the object with the given id and returns its
// single data reply, like Call.
func (c *Conn) CallID(ctx context.Context, id uint32, method string, args any) (blobmsg.Table, error) {
	var one singleReply
	err := c.callIDEach(ctx, id, method, args, true, one.add, nil)
	return one.result(err)
}

// CallIDMany invokes method on the object with the given id and returns
// all its data replies, like CallMany.
func (c *Conn) CallIDMany(ctx context.Context, id uint32, method string, args any) ([]blobmsg.Table, error) {
	k := c.newCollector()
	err := c.callIDEach(ctx, id, method, args, false, k.add, nil)
	return k.replies, err
}

// CallIDEach invokes method on the object with the given id and calls fn
// for every data reply, like CallEach.
func (c *Conn) CallIDEach(ctx context.Context, id uint32, method string, args any, fn func(blobmsg.Table) error) error {
	return c.callIDEach(ctx, id, method, args, false, func(t blobmsg.Table, _ int) error { return fn(t) }, nil)
}

func (c *Conn) callIDEach(ctx context.Context, id uint32, method string, args any, single bool, fn func(blobmsg.Table, int) error, fdx *fdExchange) error {
	if !validName(method) {
		return opError("call", "", method, ErrInvalidName)
	}
	data, err := blobmsg.Marshal(args)
	if err != nil {
		return opError("call", "", method, err)
	}
	if err := fdx.check(); err != nil {
		return opError("call", "", method, err)
	}
	done, err := c.admit(ctx)
	if err != nil {
		return opError("call", "", method, err)
	}
	defer done()
	_, err = c.invoke(ctx, time.Time{}, nil, id, method, data, single, fn, fdx)
	return opError("call", "", method, err)
}

// invoke sends one INVOKE on session s (nil: the current one). fromDaemon
// reports whether a failure status came from ubusd itself (it carries no
// object id) rather than from the object's owner.
func (c *Conn) invoke(ctx context.Context, until time.Time, s *session, id uint32, method string, data []byte, single bool, fn func(blobmsg.Table, int) error, fdx *fdExchange) (fromDaemon bool, err error) {
	var fnErr error
	err = c.do(ctx, exchange{typ: msgInvoke, single: single, until: until, sess: s, peer: id, match: peerIs(id), fd: fdx.sendFile(), wantFD: fdx != nil, build: func(m *msgBuilder) error {
		m.u32(attrObjID, id)
		m.str(attrMethod, method)
		return m.nested(attrData, func(b []byte) ([]byte, error) { return append(b, data...), nil })
	}, handle: func(_ *session, m *message) (bool, error) {
		if m.typ == msgStatus {
			fromDaemon = !m.attrs.has[attrObjID]
			err := replyStatus(m)
			if fdx != nil && m.fdLost {
				fdx.lost = true
			}
			if fdx != nil && m.fd != nil && err == nil {
				// The caller takes the descriptor.
				f := m.fd
				m.fd = nil
				if !c.fds.release(f) {
					return true, ErrClosed // closed with the connection
				}
				fdx.recv = f
			}
			return true, err
		}
		if !m.attrs.has[attrData] || fn == nil {
			return false, nil
		}
		t, err := c.decoder.DecodeTable(m.attrs.data)
		if err != nil {
			return true, err
		}
		if err := fn(t, m.size); err != nil {
			fnErr = err
			return true, nil //nolint:nilerr // fnErr is returned after the exchange
		}
		return false, nil
	}})
	if fnErr != nil {
		return false, fnErr
	}
	return fromDaemon, err
}

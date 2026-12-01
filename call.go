package ubusio

import (
	"context"
	"errors"
	"strings"

	"github.com/ddffcczz/ubusio/blobmsg"
)

// ErrMultipleReplies is returned by Call and CallID when the method sent
// more than one data reply; use CallMany or CallEach for such methods.
// The call itself was executed.
var ErrMultipleReplies = errors.New("ubusio: method sent more than one reply")

// Call invokes method on the object at path and returns its data reply,
// or nil if the method replied with a status only. A method that sends
// several data replies makes Call fail with ErrMultipleReplies (never
// silently picking one). args is encoded with blobmsg.Marshal: nil, a
// blobmsg.Table, a map with string keys or a struct.
//
// path may end in '*' if it matches exactly one object (see Lookup).
// Object ids are cached per exact path (see WithLookupCache). When ubusd
// reports a cached id as unknown, the path is looked up again and the
// call is sent once more; this is safe because the first attempt never
// reached a handler.
func (c *Conn) Call(ctx context.Context, path, method string, args any) (blobmsg.Table, error) {
	replies, err := c.CallMany(ctx, path, method, args)
	return single(replies, err, path, method)
}

// CallMany invokes method on the object at path and returns all its data
// replies in order.
func (c *Conn) CallMany(ctx context.Context, path, method string, args any) ([]blobmsg.Table, error) {
	var replies []blobmsg.Table
	err := c.CallEach(ctx, path, method, args, func(t blobmsg.Table) error {
		replies = append(replies, t)
		return nil
	})
	return replies, err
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

func single(replies []blobmsg.Table, err error, path, method string) (blobmsg.Table, error) {
	if err != nil {
		return nil, err
	}
	switch len(replies) {
	case 0:
		return nil, nil
	case 1:
		return replies[0], nil
	}
	return nil, opError("call", path, method, ErrMultipleReplies)
}

// CallEach invokes method on the object at path and calls fn for every
// data reply, in order. Methods may send any number of data replies
// before their final status. If fn returns an error, the remaining
// replies are discarded and that error is returned.
func (c *Conn) CallEach(ctx context.Context, path, method string, args any, fn func(blobmsg.Table) error) error {
	if !validName(path) || !validName(method) {
		return opError("call", path, method, ErrInvalidName)
	}
	data, err := blobmsg.Marshal(args)
	if err != nil {
		return opError("call", path, method, err)
	}
	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	id, cached := c.cacheGet(path)
	if strings.HasSuffix(path, "*") {
		cached = false
	}
	if !cached {
		if id, err = c.Lookup(ctx, path); err != nil {
			return err
		}
	}
	fromDaemon, err := c.invoke(ctx, id, method, data, fn)
	if cached && fromDaemon && errors.Is(err, StatusNotFound) {
		c.cacheDrop(path, id)
		if id, err = c.Lookup(ctx, path); err != nil {
			return err
		}
		_, err = c.invoke(ctx, id, method, data, fn)
	}
	return opError("call", path, method, err)
}

// CallID invokes method on the object with the given id and returns its
// single data reply, like Call.
func (c *Conn) CallID(ctx context.Context, id uint32, method string, args any) (blobmsg.Table, error) {
	replies, err := c.CallIDMany(ctx, id, method, args)
	return single(replies, err, "", method)
}

// CallIDMany invokes method on the object with the given id and returns
// all its data replies.
func (c *Conn) CallIDMany(ctx context.Context, id uint32, method string, args any) ([]blobmsg.Table, error) {
	var replies []blobmsg.Table
	err := c.CallIDEach(ctx, id, method, args, func(t blobmsg.Table) error {
		replies = append(replies, t)
		return nil
	})
	return replies, err
}

// CallIDEach invokes method on the object with the given id and calls fn
// for every data reply, like CallEach.
func (c *Conn) CallIDEach(ctx context.Context, id uint32, method string, args any, fn func(blobmsg.Table) error) error {
	if !validName(method) {
		return opError("call", "", method, ErrInvalidName)
	}
	data, err := blobmsg.Marshal(args)
	if err != nil {
		return opError("call", "", method, err)
	}
	_, err = c.invoke(ctx, id, method, data, fn)
	return opError("call", "", method, err)
}

// invoke sends one INVOKE. fromDaemon reports whether a failure status
// came from ubusd itself (it carries no object id) rather than from the
// object's owner.
func (c *Conn) invoke(ctx context.Context, id uint32, method string, data []byte, fn func(blobmsg.Table) error) (fromDaemon bool, err error) {
	var fnErr error
	err = c.roundTrip(ctx, msgInvoke, id, peerIs(id), func(m *msgBuilder) error {
		m.u32(attrObjID, id)
		m.str(attrMethod, method)
		return m.nested(attrData, func(b []byte) ([]byte, error) { return append(b, data...), nil })
	}, func(_ *session, m *message) (bool, error) {
		if m.typ == msgStatus {
			fromDaemon = !m.attrs.has[attrObjID]
			return true, replyStatus(m)
		}
		if !m.attrs.has[attrData] || fn == nil {
			return false, nil
		}
		t, err := c.decoder.DecodeTable(m.attrs.data)
		if err != nil {
			return true, err
		}
		if err := fn(t); err != nil {
			fnErr = err
			return true, nil
		}
		return false, nil
	})
	if fnErr != nil {
		return false, fnErr
	}
	return fromDaemon, err
}

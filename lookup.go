package ubusio

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/ddffcczz/ubusio/blobmsg"
)

// ObjectInfo describes a published object as reported by ubusd.
type ObjectInfo struct {
	Path   string
	ID     uint32
	TypeID uint32
	// Signature lists the methods visible to this client (ubusd hides
	// methods denied by ACLs) in the order reported by ubusd.
	Signature []MethodSignature
}

// MethodSignature describes a method and its declared arguments.
type MethodSignature struct {
	Name string
	Args []ArgSignature
}

// ArgSignature is a declared method argument.
type ArgSignature struct {
	Name string
	Type blobmsg.Type
}

// ErrMultipleObjects is returned by Lookup (and Call) when a wildcard
// path matches more than one object; use Objects to list them.
var ErrMultipleObjects = errors.New("ubusio: path matches more than one object")

// Lookup returns the id of the object published at path. A path ending
// in '*' is a prefix pattern that must match exactly one object:
// several matches give ErrMultipleObjects, none StatusNotFound.
func (c *Conn) Lookup(ctx context.Context, path string) (uint32, error) {
	if !validName(path) {
		return 0, opError("lookup", path, "", ErrInvalidName)
	}
	done, err := c.admit(ctx)
	if err != nil {
		return 0, opError("lookup", path, "", err)
	}
	defer done()
	until := c.defaultUntil(ctx)
	s, err := c.sessionUntil(ctx, until)
	if err != nil {
		return 0, opError("lookup", path, "", err)
	}
	return c.lookupID(ctx, until, s, path)
}

// lookupID is Lookup on session s for an operation that is already
// admitted. Ids are valid only on the session they were looked up on.
func (c *Conn) lookupID(ctx context.Context, until time.Time, s *session, path string) (uint32, error) {
	objs, err := c.lookup(ctx, until, s, path, false)
	if err != nil {
		return 0, opError("lookup", path, "", err)
	}
	if strings.HasSuffix(path, "*") {
		switch len(objs) {
		case 0:
			return 0, opError("lookup", path, "", StatusNotFound)
		case 1:
			return objs[0].ID, nil
		}
		return 0, opError("lookup", path, "", ErrMultipleObjects)
	}
	for _, o := range objs {
		if o.Path == path {
			c.cachePut(path, s, o.ID)
			return o.ID, nil
		}
	}
	return 0, opError("lookup", path, "", StatusNotFound)
}

// Objects lists published objects. An empty pattern lists all objects,
// a pattern ending in '*' lists the objects whose path starts with the
// part before it, and any other pattern matches one exact path. No match
// yields an empty list and no error.
//
// The number of objects and their total size are limited like call
// results (WithReplyLimits, default 1024 objects and 4 MiB); beyond that
// Objects returns the objects received so far together with
// ErrTooManyReplies. Raise the limits for systems with more objects.
//
// On ubus releases without lookup queuing (e.g. OpenWrt 21.02) ubusd may
// silently drop parts of very large listings; prefer prefix patterns and
// always use a context deadline there.
func (c *Conn) Objects(ctx context.Context, pattern string) ([]ObjectInfo, error) {
	if pattern != "" && !validName(pattern) {
		return nil, opError("lookup", pattern, "", ErrInvalidName)
	}
	done, err := c.admit(ctx)
	if err != nil {
		return nil, opError("lookup", pattern, "", err)
	}
	defer done()
	objs, err := c.lookup(ctx, time.Time{}, nil, pattern, true)
	if err != nil {
		if err == StatusNotFound {
			return []ObjectInfo{}, nil
		}
		return objs, opError("lookup", pattern, "", err)
	}
	return objs, nil
}

func (c *Conn) lookup(ctx context.Context, until time.Time, s *session, path string, signatures bool) ([]ObjectInfo, error) {
	var objs []ObjectInfo
	var perr error
	var bytes int
	listing := path == "" || strings.HasSuffix(path, "*")
	err := c.do(ctx, exchange{typ: msgLookup, until: until, match: peerIs(0), sess: s, build: func(m *msgBuilder) error {
		if path != "" {
			m.str(attrObjPath, path)
		}
		return nil
	}, handle: func(_ *session, m *message) (bool, error) {
		if m.typ == msgStatus {
			return true, replyStatus(m)
		}
		a := &m.attrs
		if !a.has[attrObjPath] || !a.has[attrObjID] {
			return false, nil
		}
		// Listings are bounded like call results (WithReplyLimits); the
		// single object of an exact path is not a listing.
		bytes += m.size
		if listing && (len(objs) >= c.opts.maxReplies || bytes > c.opts.maxReplyBytes) {
			return true, ErrTooManyReplies
		}
		o := ObjectInfo{Path: a.objPath, ID: a.objID, TypeID: a.objType}
		if signatures && a.has[attrSignature] {
			sig, err := c.parseSignature(a.signature)
			if err != nil && perr == nil {
				perr = err
			}
			o.Signature = sig
		}
		objs = append(objs, o)
		return false, nil
	}})
	if err != nil {
		if errors.Is(err, ErrTooManyReplies) {
			return objs, err // what was collected before the limit
		}
		return nil, err
	}
	if perr != nil {
		return nil, perr
	}
	if objs == nil {
		objs = []ObjectInfo{}
	}
	return objs, nil
}

func (c *Conn) parseSignature(b []byte) ([]MethodSignature, error) {
	t, err := c.decoder.DecodeTable(b)
	if err != nil {
		return nil, err
	}
	sig := make([]MethodSignature, 0, len(t))
	for _, f := range t {
		ms := MethodSignature{Name: f.Name}
		if args, ok := f.Value.(blobmsg.Table); ok {
			for _, a := range args {
				var typ blobmsg.Type
				switch v := a.Value.(type) {
				case int32:
					typ = blobmsg.Type(v)
				case int8:
					typ = blobmsg.Type(v)
				case int16:
					typ = blobmsg.Type(v)
				case int64:
					typ = blobmsg.Type(v)
				}
				ms.Args = append(ms.Args, ArgSignature{Name: a.Name, Type: typ})
			}
		}
		sig = append(sig, ms)
	}
	return sig, nil
}

// cacheGet returns the id cached for path on session s. An entry from
// another session is ignored: ubusd assigns new ids after a restart, and
// a lookup still running on an old session may record its result after
// the new session was installed.
func (c *Conn) cacheGet(path string, s *session) (id uint32, isCached bool) {
	if !c.opts.lookupCache {
		return 0, false
	}
	c.cacheMu.Lock()
	defer c.cacheMu.Unlock()
	if b, ok := c.idCache[path]; ok && b.s == s {
		return b.id, true
	}
	return 0, false
}

func (c *Conn) cachePut(path string, s *session, id uint32) {
	if !c.opts.lookupCache {
		return
	}
	c.cacheMu.Lock()
	c.idCache[path] = binding{s: s, id: id}
	c.cacheMu.Unlock()
}

func (c *Conn) cacheDrop(path string, s *session, id uint32) {
	c.cacheMu.Lock()
	if c.idCache[path] == (binding{s: s, id: id}) {
		delete(c.idCache, path)
	}
	c.cacheMu.Unlock()
}

func (c *Conn) cacheReset() {
	c.cacheMu.Lock()
	c.idCache = make(map[string]binding)
	c.cacheMu.Unlock()
}

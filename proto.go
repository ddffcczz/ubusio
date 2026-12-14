package ubusio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync/atomic"

	"github.com/ddffcczz/ubusio/internal/blob"
)

// Message types.
const (
	msgHello        = 0
	msgStatus       = 1
	msgData         = 2
	msgPing         = 3
	msgLookup       = 4
	msgInvoke       = 5
	msgAddObject    = 6
	msgRemoveObject = 7
	msgSubscribe    = 8
	msgUnsubscribe  = 9
	msgNotify       = 10
	msgMonitor      = 11
)

// Message attribute ids.
const (
	attrStatus      = 1
	attrObjPath     = 2
	attrObjID       = 3
	attrMethod      = 4
	attrObjType     = 5
	attrSignature   = 6
	attrData        = 7
	attrTarget      = 8
	attrActive      = 9
	attrNoReply     = 10
	attrSubscribers = 11
	attrUser        = 12
	attrGroup       = 13
	attrMax         = 14
)

// Well-known object ids inside ubusd.
const (
	systemObjectEvent   = 1
	systemObjectMonitor = 3
	systemObjectMax     = 1024
)

const (
	msgHeaderLen = 8
	// frameHeaderLen is the message header plus the blob header of the
	// attribute container that follows it.
	frameHeaderLen = msgHeaderLen + blob.HeaderLen
)

// DefaultMaxMessageSize is the largest message ubusd accepts by default
// (UBUS_MAX_MSGLEN). ubusd closes the connection of a client that sends a
// bigger one.
const DefaultMaxMessageSize = 1 << 20

var errProtocol = errors.New("ubusio: protocol error")

// readSlack is the headroom above the configured maximum message size
// accepted for incoming messages.
const readSlack = 64 << 10

type header struct {
	typ  uint8
	seq  uint16
	peer uint32
}

// message is a decoded incoming message. Payload slices alias the frame
// buffer, which is owned by the message.
type message struct {
	header
	attrs msgAttrs
	size  int // body length in bytes
	// fd is the descriptor that came with a STATUS or INVOKE message. It
	// is tracked by Conn.fds until it is handed to its consumer or
	// dropped.
	fd *os.File
	// fdLost is set when ancillary data of the message was lost.
	fdLost bool
}

// msgAttrs holds the parsed top-level attributes of a message. has records
// which attributes were present.
type msgAttrs struct {
	has         [attrMax]bool
	status      int32
	objPath     string
	objID       uint32
	method      string
	objType     uint32
	signature   []byte
	data        []byte
	target      uint32
	active      bool
	noReply     bool
	subscribers []byte
	user        string
	group       string
}

// msgBuilder assembles an outgoing message.
type msgBuilder struct {
	buf      []byte
	firstErr error
}

func newMsg(typ uint8, seq uint16, peer uint32) *msgBuilder {
	b := make([]byte, frameHeaderLen, 256)
	b[0] = 0 // protocol version
	b[1] = typ
	binary.BigEndian.PutUint16(b[2:], seq)
	binary.BigEndian.PutUint32(b[4:], peer)
	return &msgBuilder{buf: b}
}

func (m *msgBuilder) u32(id uint8, v uint32) {
	m.keepFirstErr(blob.Append(m.buf, id, false, binary.BigEndian.AppendUint32(nil, v)))
}

func (m *msgBuilder) u8(id uint8, v uint8) {
	m.keepFirstErr(blob.Append(m.buf, id, false, []byte{v}))
}

func (m *msgBuilder) str(id uint8, s string) {
	var off int
	m.buf, off = blob.Begin(m.buf)
	m.buf = append(m.buf, s...)
	m.buf = append(m.buf, 0)
	m.keepFirstErr(blob.End(m.buf, off, id, false))
}

func (m *msgBuilder) keepFirstErr(buf []byte, err error) {
	m.buf = buf
	if m.firstErr == nil {
		m.firstErr = err
	}
}

// nested appends an attribute whose payload is produced by fill.
func (m *msgBuilder) nested(id uint8, fill func([]byte) ([]byte, error)) error {
	var off int
	m.buf, off = blob.Begin(m.buf)
	out, err := fill(m.buf)
	if err != nil {
		m.buf = m.buf[:off]
		return err
	}
	m.buf, err = blob.End(out, off, id, false)
	return err
}

// finish writes the container header and returns the frame. maxSize
// limits the container (the part ubusd measures).
func (m *msgBuilder) finish(maxSize int) ([]byte, error) {
	if m.firstErr != nil {
		return nil, fmt.Errorf("%w: %v", ErrMessageTooLarge, m.firstErr)
	}
	n := len(m.buf) - msgHeaderLen
	if n > maxSize || n > blob.MaxLen {
		return nil, ErrMessageTooLarge
	}
	blob.PutHeader(m.buf[msgHeaderLen:], 0, false, n)
	return m.buf, nil
}

// readFrame reads one complete message from r. The returned buffer is
// freshly allocated.
func readFrame(r io.Reader, hdrBuf []byte, maxSize int) (header, []byte, error) {
	if _, err := io.ReadFull(r, hdrBuf[:frameHeaderLen]); err != nil {
		return header{}, nil, err
	}
	return finishFrame(r, hdrBuf, maxSize, nil)
}

// finishFrame parses the message header in hdrBuf and reads the rest of
// the message from r.
//
// bigMonitor, if set and true, accepts MONITOR messages up to ubusd's
// default limit even when maxSize is smaller.
func finishFrame(r io.Reader, hdrBuf []byte, maxSize int, bigMonitor *atomic.Bool) (header, []byte, error) {
	h := header{
		typ:  hdrBuf[1],
		seq:  binary.BigEndian.Uint16(hdrBuf[2:]),
		peer: binary.BigEndian.Uint32(hdrBuf[4:]),
	}
	_, _, n := blob.ParseHeader(hdrBuf[msgHeaderLen:])
	if n < blob.HeaderLen {
		return h, nil, fmt.Errorf("%w: invalid message length", errProtocol)
	}
	// ubusd adds a few attributes (object id, caller user and group)
	// when forwarding a request that was just under its limit, so
	// incoming messages get some headroom.
	if h.typ == msgMonitor && maxSize < DefaultMaxMessageSize && bigMonitor != nil && bigMonitor.Load() {
		// Monitor reports wrap messages of other clients, which are
		// bounded by ubusd's limit, not by ours.
		maxSize = DefaultMaxMessageSize
	}
	if n > maxSize+readSlack {
		return h, nil, fmt.Errorf("%w: incoming message exceeds size limit", errProtocol)
	}
	body := make([]byte, n-blob.HeaderLen)
	if _, err := io.ReadFull(r, body); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return h, nil, err
	}
	return h, body, nil
}

// parseAttrs validates and extracts the top-level attributes. Unknown
// attribute ids are ignored for forward compatibility.
func parseAttrs(b []byte) (msgAttrs, error) {
	var a msgAttrs
	err := blob.Walk(b, func(at blob.Attr) error {
		id := at.ID
		if int(id) >= attrMax || id == 0 {
			return nil
		}
		d := at.Data
		switch id {
		case attrStatus, attrObjID, attrObjType, attrTarget:
			if len(d) != 4 {
				return errors.New("bad int32 attribute")
			}
			v := binary.BigEndian.Uint32(d)
			switch id {
			case attrStatus:
				a.status = int32(v)
			case attrObjID:
				a.objID = v
			case attrObjType:
				a.objType = v
			case attrTarget:
				a.target = v
			}
		case attrActive, attrNoReply:
			if len(d) != 1 {
				return errors.New("bad int8 attribute")
			}
			if id == attrActive {
				a.active = d[0] != 0
			} else {
				a.noReply = d[0] != 0
			}
		case attrObjPath, attrMethod, attrUser, attrGroup:
			s, err := cString(d)
			if err != nil {
				return err
			}
			switch id {
			case attrObjPath:
				a.objPath = s
			case attrMethod:
				a.method = s
			case attrUser:
				a.user = s
			case attrGroup:
				a.group = s
			}
		case attrSignature:
			a.signature = d
		case attrData:
			a.data = d
		case attrSubscribers:
			a.subscribers = d
		}
		a.has[id] = true
		return nil
	})
	if err != nil {
		return msgAttrs{}, fmt.Errorf("%w: %v", errProtocol, err)
	}
	return a, nil
}

func cString(d []byte) (string, error) {
	if len(d) == 0 || d[len(d)-1] != 0 {
		return "", errors.New("string attribute not NUL-terminated")
	}
	if bytes.IndexByte(d[:len(d)-1], 0) >= 0 {
		return "", errors.New("string attribute contains NUL")
	}
	return string(d[:len(d)-1]), nil
}

// u32List decodes a nested list of int32 attributes (subscriber ids).
func u32List(b []byte) ([]uint32, error) {
	var ids []uint32
	err := blob.Walk(b, func(a blob.Attr) error {
		if len(a.Data) != 4 {
			return fmt.Errorf("%w: bad id list", errProtocol)
		}
		ids = append(ids, binary.BigEndian.Uint32(a.Data))
		return nil
	})
	return ids, err
}

// validName reports whether s can be sent as a string attribute.
func validName(s string) bool {
	return s != "" && strings.IndexByte(s, 0) < 0
}

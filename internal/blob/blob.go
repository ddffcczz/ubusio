// Package blob implements the raw blob attribute framing shared by the
// ubus message layer and the blobmsg encoding.
//
// An attribute is a 32-bit big-endian header followed by its payload and
// zero padding up to a 4-byte boundary. The header packs, from the most
// significant bit: an "extended" flag (1 bit), the attribute id (7 bits)
// and the attribute length (24 bits). The length counts the header and
// the payload but not the padding.
package blob

import (
	"encoding/binary"
	"errors"
)

const (
	// HeaderLen is the size of an attribute header.
	HeaderLen = 4
	// Align is the attribute alignment.
	Align = 4
	// MaxLen is the largest encodable attribute length (header included).
	MaxLen = 1<<24 - 1
	// MaxID is the largest attribute id.
	MaxID = 0x7f

	extendedBit = 1 << 31
	idShift     = 24
	idMask      = 0x7f << idShift
	lenMask     = MaxLen
)

var (
	// ErrTruncated reports an attribute that extends beyond its buffer.
	ErrTruncated = errors.New("blob: truncated attribute")
	// ErrBadLength reports an attribute length shorter than its header.
	ErrBadLength = errors.New("blob: invalid attribute length")
	// ErrTooLarge reports an attribute that does not fit the 24-bit length.
	ErrTooLarge = errors.New("blob: attribute too large")
)

// Pad returns n rounded up to the attribute alignment.
func Pad(n int) int { return (n + Align - 1) &^ (Align - 1) }

// Attr is a parsed view of one attribute. Data aliases the input buffer.
type Attr struct {
	ID       uint8
	Extended bool
	Data     []byte
}

// PutHeader writes an attribute header into b[0:4].
func PutHeader(b []byte, id uint8, extended bool, length int) {
	v := uint32(id)<<idShift&idMask | uint32(length)&lenMask
	if extended {
		v |= extendedBit
	}
	binary.BigEndian.PutUint32(b, v)
}

// ParseHeader decodes an attribute header.
func ParseHeader(b []byte) (id uint8, extended bool, length int) {
	v := binary.BigEndian.Uint32(b)
	return uint8((v & idMask) >> idShift), v&extendedBit != 0, int(v & lenMask)
}

// Begin appends a placeholder header for a nested attribute and returns
// the extended buffer and the offset to pass to End.
func Begin(dst []byte) ([]byte, int) {
	off := len(dst)
	return append(dst, 0, 0, 0, 0), off
}

// End finalises an attribute started at off: it writes the header with the
// length of everything appended since Begin and pads dst to the alignment.
func End(dst []byte, off int, id uint8, extended bool) ([]byte, error) {
	n := len(dst) - off
	if n > MaxLen {
		return dst[:off], ErrTooLarge
	}
	PutHeader(dst[off:], id, extended, n)
	return appendPadding(dst), nil
}

// Append appends a complete attribute with the given payload.
func Append(dst []byte, id uint8, extended bool, payload []byte) ([]byte, error) {
	dst, off := Begin(dst)
	dst = append(dst, payload...)
	return End(dst, off, id, extended)
}

func appendPadding(dst []byte) []byte {
	for len(dst)%Align != 0 {
		dst = append(dst, 0)
	}
	return dst
}

// Next splits the first attribute off b. It returns the attribute and the
// remaining bytes after the attribute and its padding. Missing padding is
// tolerated after the final attribute of a buffer; padding content is not
// checked.
func Next(b []byte) (Attr, []byte, error) {
	if len(b) < HeaderLen {
		return Attr{}, nil, ErrTruncated
	}
	id, ext, n := ParseHeader(b)
	if n < HeaderLen {
		return Attr{}, nil, ErrBadLength
	}
	if n > len(b) {
		return Attr{}, nil, ErrTruncated
	}
	a := Attr{ID: id, Extended: ext, Data: b[HeaderLen:n:n]}
	p := Pad(n)
	if p > len(b) {
		p = len(b)
	}
	return a, b[p:], nil
}

// Walk calls fn for every attribute in b, in order. It stops at the first
// framing error or the first error returned by fn.
func Walk(b []byte, fn func(Attr) error) error {
	for len(b) > 0 {
		a, rest, err := Next(b)
		if err != nil {
			return err
		}
		if err := fn(a); err != nil {
			return err
		}
		b = rest
	}
	return nil
}

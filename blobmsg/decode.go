package blobmsg

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/ddffcczz/ubusio/internal/blob"
)

// ErrMalformed is wrapped by every decoding error caused by invalid input.
var ErrMalformed = errors.New("blobmsg: malformed message")

// DecodeError describes invalid input. It carries the byte offset of the
// offending attribute (relative to the start of the decoded buffer) and a
// short reason; it never contains payload bytes or field names.
type DecodeError struct {
	Offset int
	Reason string
}

func (e *DecodeError) Error() string {
	return fmt.Sprintf("blobmsg: malformed message at offset %d: %s", e.Offset, e.Reason)
}

// Unwrap makes errors.Is(err, ErrMalformed) true.
func (e *DecodeError) Unwrap() error { return ErrMalformed }

// DefaultMaxSize is the default input size limit of a Decoder.
const DefaultMaxSize = 16 << 20

// Decoder decodes blobmsg data with configurable limits. The zero value
// uses DefaultMaxDepth and DefaultMaxSize.
type Decoder struct {
	// MaxDepth limits nesting; the top-level table or array is depth 1.
	MaxDepth int
	// MaxSize limits the input length in bytes.
	MaxSize int
}

// Unmarshal decodes a blobmsg table attribute list (the payload of a ubus
// data attribute) with the default limits.
func Unmarshal(b []byte) (Table, error) {
	var d Decoder
	return d.DecodeTable(b)
}

// DecodeTable decodes b as the attribute list of a table: every attribute
// must carry a non-empty name.
func (d *Decoder) DecodeTable(b []byte) (Table, error) {
	st, err := d.start(b)
	if err != nil {
		return nil, err
	}
	return st.table(b, 0, 1)
}

// DecodeArray decodes b as the attribute list of an array. Element names,
// if present, are ignored.
func (d *Decoder) DecodeArray(b []byte) (Array, error) {
	st, err := d.start(b)
	if err != nil {
		return nil, err
	}
	return st.array(b, 0, 1)
}

// DecodeValue decodes a single complete blobmsg attribute, returning its
// name and value. Trailing bytes after the attribute and its padding are
// an error.
func (d *Decoder) DecodeValue(b []byte) (string, any, error) {
	st, err := d.start(b)
	if err != nil {
		return "", nil, err
	}
	a, rest, err := blob.Next(b)
	if err != nil {
		return "", nil, st.fail(0, err.Error())
	}
	if len(rest) != 0 {
		return "", nil, st.fail(len(b)-len(rest), "trailing data")
	}
	return st.attr(a, 0, 1)
}

type decodeState struct {
	maxDepth int
}

func (d *Decoder) start(b []byte) (*decodeState, error) {
	maxSize := d.MaxSize
	if maxSize <= 0 {
		maxSize = DefaultMaxSize
	}
	if len(b) > maxSize {
		return nil, &DecodeError{Offset: 0, Reason: "input exceeds size limit"}
	}
	st := &decodeState{maxDepth: d.MaxDepth}
	if st.maxDepth <= 0 {
		st.maxDepth = DefaultMaxDepth
	}
	return st, nil
}

func (st *decodeState) fail(off int, reason string) error {
	return &DecodeError{Offset: off, Reason: reason}
}

// each walks the attribute list b located at base, reporting framing errors
// with absolute offsets.
func (st *decodeState) each(b []byte, base int, fn func(a blob.Attr, off int) error) error {
	total := len(b)
	for len(b) > 0 {
		off := base + total - len(b)
		a, rest, err := blob.Next(b)
		if err != nil {
			return st.fail(off, err.Error())
		}
		if err := fn(a, off); err != nil {
			return err
		}
		b = rest
	}
	return nil
}

func (st *decodeState) table(b []byte, base, depth int) (Table, error) {
	if depth > st.maxDepth {
		return nil, st.fail(base, "nesting too deep")
	}
	t := Table{}
	err := st.each(b, base, func(a blob.Attr, off int) error {
		name, v, err := st.attr(a, off, depth)
		if err != nil {
			return err
		}
		if name == "" {
			return st.fail(off, "table element without name")
		}
		t = append(t, Field{Name: name, Value: v})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return t, nil
}

func (st *decodeState) array(b []byte, base, depth int) (Array, error) {
	if depth > st.maxDepth {
		return nil, st.fail(base, "nesting too deep")
	}
	arr := Array{}
	err := st.each(b, base, func(a blob.Attr, off int) error {
		_, v, err := st.attr(a, off, depth)
		if err != nil {
			return err
		}
		arr = append(arr, v)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return arr, nil
}

// attr decodes one attribute found at off. Attributes without the
// extended bit carry no name header; their payload starts right after the
// blob header.
func (st *decodeState) attr(a blob.Attr, off, depth int) (string, any, error) {
	data := a.Data
	dataOff := off + blob.HeaderLen
	var name string
	if a.Extended {
		if len(data) < 3 {
			return "", nil, st.fail(off, "short name header")
		}
		n := int(binary.BigEndian.Uint16(data))
		hdr := blob.Pad(2 + n + 1)
		if hdr > len(data) {
			return "", nil, st.fail(off, "name exceeds attribute")
		}
		if data[2+n] != 0 {
			return "", nil, st.fail(off, "name not NUL-terminated")
		}
		nb := data[2 : 2+n]
		for _, c := range nb {
			if c == 0 {
				return "", nil, st.fail(off, "name contains NUL")
			}
		}
		name = string(nb)
		data = data[hdr:]
		dataOff += hdr
	}

	switch t := Type(a.ID); t {
	case TypeUnspec:
		return name, nil, nil
	case TypeTable:
		v, err := st.table(data, dataOff, depth+1)
		return name, v, err
	case TypeArray:
		v, err := st.array(data, dataOff, depth+1)
		return name, v, err
	case TypeString:
		if len(data) == 0 || data[len(data)-1] != 0 {
			return "", nil, st.fail(off, "string not NUL-terminated")
		}
		s := data[:len(data)-1]
		for _, c := range s {
			if c == 0 {
				return "", nil, st.fail(off, "string contains NUL")
			}
		}
		return name, string(s), nil
	case TypeInt8:
		if len(data) != 1 {
			return "", nil, st.fail(off, "bad int8 length")
		}
		return name, int8(data[0]), nil
	case TypeInt16:
		if len(data) != 2 {
			return "", nil, st.fail(off, "bad int16 length")
		}
		return name, int16(binary.BigEndian.Uint16(data)), nil
	case TypeInt32:
		if len(data) != 4 {
			return "", nil, st.fail(off, "bad int32 length")
		}
		return name, int32(binary.BigEndian.Uint32(data)), nil
	case TypeInt64:
		if len(data) != 8 {
			return "", nil, st.fail(off, "bad int64 length")
		}
		return name, int64(binary.BigEndian.Uint64(data)), nil
	case TypeDouble:
		if len(data) != 8 {
			return "", nil, st.fail(off, "bad double length")
		}
		return name, math.Float64frombits(binary.BigEndian.Uint64(data)), nil
	default:
		return "", nil, st.fail(off, "unknown type")
	}
}

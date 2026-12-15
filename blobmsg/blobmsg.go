// Package blobmsg encodes and decodes the blobmsg format, the typed,
// self-describing message encoding used by ubus.
//
// # Wire format
//
// A blobmsg value is a blob attribute whose 7-bit id carries the value
// type (see [Type]). Attributes inside a table carry a name: the
// "extended" header bit is set and the payload starts with a 16-bit
// big-endian name length, the name bytes and a NUL, padded to 4 bytes.
// Integers and doubles are big-endian; strings are NUL-terminated; every
// attribute is padded to a 4-byte boundary.
//
// # Go representation
//
// Decoded values use these Go types:
//
//	TypeUnspec -> nil
//	TypeArray  -> Array
//	TypeTable  -> Table
//	TypeString -> string
//	TypeInt64  -> int64
//	TypeInt32  -> int32
//	TypeInt16  -> int16
//	TypeInt8   -> int8   (also used on the wire for booleans)
//	TypeDouble -> float64
//
// A Table keeps the field order, the exact wire type of every value and
// any duplicate names found on the wire, so decoding is lossless (except
// for the payload of UNSPEC values, which carries no meaning).
//
// Higher-level views are strict by default: [Table.Map] converts to
// map[string]any (INT8 becomes bool) and [Decode] fills Go structs; both
// reject duplicate names unless last-wins is requested explicitly.
// [Decode] never maps to Go int: destinations use explicit widths and
// values that do not fit are errors.
//
// When encoding, Go values are mapped as follows: bool -> INT8, int8 ->
// INT8, int16 -> INT16, int32 -> INT32, int64 -> INT64, other integer
// types -> INT32 if the value fits, else INT64; float32/float64 -> DOUBLE;
// string -> STRING; nil -> UNSPEC; Table, map[string]any and other maps
// with string keys -> TABLE (maps are encoded in sorted key order);
// structs -> TABLE (see [Encode]); Array, []any and slices of the
// supported scalar types -> ARRAY.
//
// All multi-byte values are read and written with encoding/binary, so
// alignment of the input buffer does not matter on any architecture.
package blobmsg

import (
	"fmt"
	"slices"
)

// Type is a blobmsg value type as carried in the attribute id.
type Type uint8

// Blobmsg value types.
const (
	TypeUnspec Type = 0
	TypeArray  Type = 1
	TypeTable  Type = 2
	TypeString Type = 3
	TypeInt64  Type = 4
	TypeInt32  Type = 5
	TypeInt16  Type = 6
	TypeInt8   Type = 7
	TypeDouble Type = 8

	// TypeBool is the wire type used for booleans.
	TypeBool = TypeInt8
)

var typeNames = [...]string{"unspec", "array", "table", "string", "int64", "int32", "int16", "int8", "double"}

func (t Type) String() string {
	if int(t) < len(typeNames) {
		return typeNames[t]
	}
	return fmt.Sprintf("type(%d)", uint8(t))
}

// Field is a named value inside a Table.
type Field struct {
	Name  string
	Value any
}

// Table is an ordered list of named values (a blobmsg table). It may
// contain duplicate names when decoded from the wire.
type Table []Field

// Array is an ordered list of unnamed values (a blobmsg array).
type Array []any

// Get returns the value of the last field called name. The last
// occurrence wins, as with the C blobmsg parser.
func (t Table) Get(name string) (any, bool) {
	for _, v := range slices.Backward(t) {
		if v.Name == name {
			return v.Value, true
		}
	}
	return nil, false
}

// String returns the string field called name.
func (t Table) String(name string) (string, bool) {
	v, _ := t.Get(name)
	s, ok := v.(string)
	return s, ok
}

// Int returns the integer field called name, whatever its width.
func (t Table) Int(name string) (int64, bool) {
	v, _ := t.Get(name)
	return asInt(v)
}

// Bool returns the boolean field called name. Integer values of any width
// are accepted; non-zero is true.
func (t Table) Bool(name string) (bool, bool) {
	v, _ := t.Get(name)
	if b, ok := v.(bool); ok {
		return b, true
	}
	n, ok := asInt(v)
	return n != 0, ok
}

// Float returns the double field called name.
func (t Table) Float(name string) (float64, bool) {
	v, _ := t.Get(name)
	f, ok := v.(float64)
	return f, ok
}

// Table returns the nested table field called name.
func (t Table) Table(name string) (Table, bool) {
	v, _ := t.Get(name)
	n, ok := v.(Table)
	return n, ok
}

// Array returns the nested array field called name.
func (t Table) Array(name string) (Array, bool) {
	v, _ := t.Get(name)
	a, ok := v.(Array)
	return a, ok
}

func asInt(v any) (int64, bool) {
	switch n := v.(type) {
	case int8:
		return int64(n), true
	case int16:
		return int64(n), true
	case int32:
		return int64(n), true
	case int64:
		return n, true
	}
	return 0, false
}

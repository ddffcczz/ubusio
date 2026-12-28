package blobmsg

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"

	"github.com/ddffcczz/ubusio/internal/blob"
)

// Encoding errors. Errors never include encoded values.
var (
	ErrUnsupportedType = errors.New("blobmsg: unsupported Go type")
	ErrNameTooLong     = errors.New("blobmsg: name too long")
	ErrNUL             = errors.New("blobmsg: string or name contains NUL")
	ErrTooLarge        = errors.New("blobmsg: attribute exceeds maximum length")
	ErrTooDeep         = errors.New("blobmsg: nesting too deep")
	ErrIntRange        = errors.New("blobmsg: integer out of range")
)

// MaxNameLen is the longest field name that can be encoded.
const MaxNameLen = math.MaxUint16

// DefaultMaxDepth is the default nesting limit for encoding and decoding.
// The top-level table counts as depth 1.
const DefaultMaxDepth = 32

// Marshal encodes v as the attribute list of a blobmsg table, the form
// used for ubus message data. v must be nil, a Table or a map with string
// keys.
func Marshal(v any) ([]byte, error) {
	return AppendTable(nil, v)
}

// AppendTable appends the encoding of the table v (see [Marshal]) to dst.
// On error dst is returned unchanged.
func AppendTable(dst []byte, v any) ([]byte, error) {
	if v == nil {
		return dst, nil
	}
	out, err := appendFields(dst, v, 1)
	if err != nil {
		return dst, err
	}
	return out, nil
}

// AppendValue appends a single blobmsg attribute with the given name and
// value to dst. An empty name produces an unnamed attribute, as used for
// array elements. On error dst is returned unchanged.
func AppendValue(dst []byte, name string, v any) ([]byte, error) {
	out, err := appendValue(dst, name, v, 1)
	if err != nil {
		return dst, err
	}
	return out, nil
}

func appendFields(dst []byte, v any, depth int) ([]byte, error) {
	if depth > DefaultMaxDepth {
		return nil, ErrTooDeep
	}
	var err error
	switch t := v.(type) {
	case Table:
		for _, f := range t {
			if f.Name == "" {
				return nil, errors.New("blobmsg: table field without name")
			}
			if dst, err = appendValue(dst, f.Name, f.Value, depth); err != nil {
				return nil, err
			}
		}
		return dst, nil
	case map[string]any:
		return appendMap(dst, t, func(k string) any { return t[k] }, depth)
	case map[string]string:
		return appendMap(dst, t, func(k string) any { return t[k] }, depth)
	case map[string]int:
		return appendMap(dst, t, func(k string) any { return t[k] }, depth)
	case map[string]bool:
		return appendMap(dst, t, func(k string) any { return t[k] }, depth)
	case map[string]Table:
		return appendMap(dst, t, func(k string) any { return t[k] }, depth)
	}
	isStructValue, err := isStruct(v)
	if err != nil {
		return nil, err
	}
	if isStructValue {
		t, err := Encode(v)
		if err != nil {
			return nil, err
		}
		return appendFields(dst, t, depth)
	}
	if rv := reflect.ValueOf(v); isStringKeyedMap(rv) {
		return appendReflectedMap(dst, rv, depth)
	}
	return nil, fmt.Errorf("%w %T for table", ErrUnsupportedType, v)
}

func isStringKeyedMap(rv reflect.Value) bool {
	return rv.Kind() == reflect.Map && rv.Type().Key().Kind() == reflect.String
}

// isNonByteSequence excludes byte sequences: they are binary data, which
// has no array encoding here.
func isNonByteSequence(rv reflect.Value) bool {
	if rv.Kind() != reflect.Slice && rv.Kind() != reflect.Array {
		return false
	}
	return rv.Type().Elem().Kind() != reflect.Uint8
}

func appendReflectedMap(dst []byte, rv reflect.Value, depth int) ([]byte, error) {
	keys := rv.MapKeys()
	names := make([]string, len(keys))
	for i, k := range keys {
		if k.String() == "" {
			return nil, errors.New("blobmsg: table field without name")
		}
		names[i] = k.String()
	}
	slices.Sort(names)
	var err error
	for _, n := range names {
		elem := rv.MapIndex(reflect.ValueOf(n).Convert(rv.Type().Key()))
		if dst, err = appendValue(dst, n, elem.Interface(), depth); err != nil {
			return nil, err
		}
	}
	return dst, nil
}

func appendReflectedElems(dst []byte, rv reflect.Value, depth int) ([]byte, error) {
	var err error
	for i := range rv.Len() {
		if dst, err = appendValue(dst, "", rv.Index(i).Interface(), depth); err != nil {
			return nil, err
		}
	}
	return dst, nil
}

// baseScalar maps a named scalar type to its predeclared type so that it
// follows the same wire rules; ok is false for anything else.
func baseScalar(rv reflect.Value) (base any, ok bool) {
	switch rv.Kind() {
	case reflect.Bool:
		return rv.Bool(), true
	case reflect.Int:
		return int(rv.Int()), true
	case reflect.Int8:
		return int8(rv.Int()), true
	case reflect.Int16:
		return int16(rv.Int()), true
	case reflect.Int32:
		return int32(rv.Int()), true
	case reflect.Int64:
		return rv.Int(), true
	case reflect.Uint:
		return uint(rv.Uint()), true
	case reflect.Uint8:
		return uint8(rv.Uint()), true
	case reflect.Uint16:
		return uint16(rv.Uint()), true
	case reflect.Uint32:
		return uint32(rv.Uint()), true
	case reflect.Uint64:
		return rv.Uint(), true
	case reflect.Float32:
		return float32(rv.Float()), true
	case reflect.Float64:
		return rv.Float(), true
	case reflect.String:
		return rv.String(), true
	}
	return nil, false
}

func isStruct(v any) (bool, error) {
	rv, err := indirect(reflect.ValueOf(v))
	return rv.Kind() == reflect.Struct, err
}

// indirect follows pointers until a nil pointer or another kind. Pointers
// add no nesting level, so their chain has its own limit: without it a
// pointer to itself would never reach the depth limit.
func indirect(rv reflect.Value) (reflect.Value, error) {
	for hops := 0; rv.Kind() == reflect.Pointer && !rv.IsNil(); hops++ {
		if hops == DefaultMaxDepth {
			return rv, ErrTooDeep
		}
		rv = rv.Elem()
	}
	return rv, nil
}

func appendMap[V any](dst []byte, m map[string]V, get func(string) any, depth int) ([]byte, error) {
	keys := make([]string, 0, len(m))
	for k := range m {
		if k == "" {
			return nil, errors.New("blobmsg: table field without name")
		}
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var err error
	for _, k := range keys {
		if dst, err = appendValue(dst, k, get(k), depth); err != nil {
			return nil, err
		}
	}
	return dst, nil
}

func appendElems[E any](dst []byte, s []E, depth int) ([]byte, error) {
	var err error
	for _, e := range s {
		if dst, err = appendValue(dst, "", e, depth); err != nil {
			return nil, err
		}
	}
	return dst, nil
}

// beginAttr appends the attribute header placeholder and the name header.
func beginAttr(dst []byte, name string) ([]byte, int, error) {
	if len(name) > MaxNameLen {
		return nil, 0, ErrNameTooLong
	}
	if strings.IndexByte(name, 0) >= 0 {
		return nil, 0, ErrNUL
	}
	dst, off := blob.Begin(dst)
	dst = binary.BigEndian.AppendUint16(dst, uint16(len(name)))
	dst = append(dst, name...)
	dst = append(dst, 0)
	for (len(dst)-off)%blob.Align != 0 {
		dst = append(dst, 0)
	}
	return dst, off, nil
}

func endAttr(dst []byte, off int, t Type) ([]byte, error) {
	out, err := blob.End(dst, off, uint8(t), true)
	if err != nil {
		return nil, ErrTooLarge
	}
	return out, nil
}

func appendValue(dst []byte, name string, v any, depth int) ([]byte, error) {
	// Resolve the type first so that unsupported values leave no partial
	// output behind for the caller to reason about.
	var (
		t       Type
		payload func([]byte) ([]byte, error)
	)
	scalar := func(tt Type, f func([]byte) []byte) {
		t = tt
		payload = func(b []byte) ([]byte, error) { return f(b), nil }
	}
	integer := func(n int64) {
		if n >= math.MinInt32 && n <= math.MaxInt32 {
			scalar(TypeInt32, func(b []byte) []byte { return binary.BigEndian.AppendUint32(b, uint32(int32(n))) })
		} else {
			scalar(TypeInt64, func(b []byte) []byte { return binary.BigEndian.AppendUint64(b, uint64(n)) })
		}
	}
	nested := func(tt Type, f func([]byte, int) ([]byte, error)) {
		t = tt
		payload = func(b []byte) ([]byte, error) {
			if depth+1 > DefaultMaxDepth {
				return nil, ErrTooDeep
			}
			return f(b, depth+1)
		}
	}

	switch x := v.(type) {
	case nil:
		scalar(TypeUnspec, func(b []byte) []byte { return b })
	case bool:
		var u byte
		if x {
			u = 1
		}
		scalar(TypeInt8, func(b []byte) []byte { return append(b, u) })
	case int8:
		scalar(TypeInt8, func(b []byte) []byte { return append(b, byte(x)) })
	case int16:
		scalar(TypeInt16, func(b []byte) []byte { return binary.BigEndian.AppendUint16(b, uint16(x)) })
	case int32:
		scalar(TypeInt32, func(b []byte) []byte { return binary.BigEndian.AppendUint32(b, uint32(x)) })
	case int64:
		scalar(TypeInt64, func(b []byte) []byte { return binary.BigEndian.AppendUint64(b, uint64(x)) })
	case int:
		integer(int64(x))
	case uint8:
		integer(int64(x))
	case uint16:
		integer(int64(x))
	case uint32:
		integer(int64(x))
	case uint:
		if uint64(x) > math.MaxInt64 {
			return nil, ErrIntRange
		}
		integer(int64(x))
	case uint64:
		if x > math.MaxInt64 {
			return nil, ErrIntRange
		}
		integer(int64(x))
	case float32:
		scalar(TypeDouble, func(b []byte) []byte { return binary.BigEndian.AppendUint64(b, math.Float64bits(float64(x))) })
	case float64:
		scalar(TypeDouble, func(b []byte) []byte { return binary.BigEndian.AppendUint64(b, math.Float64bits(x)) })
	case string:
		if strings.IndexByte(x, 0) >= 0 {
			return nil, ErrNUL
		}
		scalar(TypeString, func(b []byte) []byte { return append(append(b, x...), 0) })
	case Table, map[string]any, map[string]string, map[string]int, map[string]bool, map[string]Table:
		nested(TypeTable, func(b []byte, d int) ([]byte, error) { return appendFields(b, v, d) })
	case Array:
		nested(TypeArray, func(b []byte, d int) ([]byte, error) { return appendElems(b, x, d) })
	case []any:
		nested(TypeArray, func(b []byte, d int) ([]byte, error) { return appendElems(b, x, d) })
	case []string:
		nested(TypeArray, func(b []byte, d int) ([]byte, error) { return appendElems(b, x, d) })
	case []int:
		nested(TypeArray, func(b []byte, d int) ([]byte, error) { return appendElems(b, x, d) })
	case []int32:
		nested(TypeArray, func(b []byte, d int) ([]byte, error) { return appendElems(b, x, d) })
	case []int64:
		nested(TypeArray, func(b []byte, d int) ([]byte, error) { return appendElems(b, x, d) })
	case []bool:
		nested(TypeArray, func(b []byte, d int) ([]byte, error) { return appendElems(b, x, d) })
	case []float64:
		nested(TypeArray, func(b []byte, d int) ([]byte, error) { return appendElems(b, x, d) })
	case []Table:
		nested(TypeArray, func(b []byte, d int) ([]byte, error) { return appendElems(b, x, d) })
	case []map[string]any:
		nested(TypeArray, func(b []byte, d int) ([]byte, error) { return appendElems(b, x, d) })
	default:
		rv := reflect.ValueOf(v)
		isStructValue, err := isStruct(v)
		if err != nil {
			return nil, err
		}
		switch {
		case isStructValue:
			t, err := Encode(v)
			if err != nil {
				return nil, err
			}
			nested(TypeTable, func(b []byte, d int) ([]byte, error) { return appendFields(b, t, d) })
		case isStringKeyedMap(rv):
			nested(TypeTable, func(b []byte, d int) ([]byte, error) { return appendReflectedMap(b, rv, d) })
		case isNonByteSequence(rv):
			nested(TypeArray, func(b []byte, d int) ([]byte, error) { return appendReflectedElems(b, rv, d) })
		default:
			base, ok := baseScalar(rv)
			if !ok {
				return nil, fmt.Errorf("%w %T", ErrUnsupportedType, v)
			}
			return appendValue(dst, name, base, depth)
		}
	}

	dst, off, err := beginAttr(dst, name)
	if err != nil {
		return nil, err
	}
	if dst, err = payload(dst); err != nil {
		return nil, err
	}
	return endAttr(dst, off, t)
}

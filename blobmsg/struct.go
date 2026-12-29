package blobmsg

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
)

// Errors of the strict mappings between tables and Go values.
var (
	// ErrDuplicateKey reports a table with the same field name more than
	// once where a unique name is required.
	ErrDuplicateKey = errors.New("blobmsg: duplicate key")
	// ErrTypeMismatch reports a value whose wire type does not fit the
	// Go destination.
	ErrTypeMismatch = errors.New("blobmsg: type mismatch")
	// ErrOverflow reports an integer that does not fit the destination.
	ErrOverflow = errors.New("blobmsg: integer overflow")
	// ErrUnknownField reports a table field without a matching struct
	// field when unknown fields are disallowed.
	ErrUnknownField = errors.New("blobmsg: unknown field")
)

// FieldError locates a mapping error. Path is the dotted field path (with
// [i] for array elements); it never contains values.
type FieldError struct {
	Path string
	Err  error
}

func (e *FieldError) Error() string { return "blobmsg: field " + e.Path + ": " + unwrapMsg(e.Err) }
func (e *FieldError) Unwrap() error { return e.Err }

func unwrapMsg(err error) string { return strings.TrimPrefix(err.Error(), "blobmsg: ") }

// MapOptions controls the conversion of tables to Go values.
type MapOptions struct {
	// LastWins accepts duplicate field names, keeping the last value (the
	// behaviour of the C blobmsg parser). By default duplicates are an
	// error.
	LastWins bool
	// DisallowUnknownFields makes table fields without a matching struct
	// field an error. By default they are ignored.
	DisallowUnknownFields bool
}

// Map converts the table to map[string]any recursively: nested tables
// become map[string]any, arrays []any and INT8 values bool. A duplicate
// field name anywhere is an error (ErrDuplicateKey); see MapLastWins.
func (t Table) Map() (map[string]any, error) {
	return t.toMap(false, nil)
}

// MapLastWins is like Map but keeps the last value of duplicate names.
func (t Table) MapLastWins() map[string]any {
	m, _ := t.toMap(true, nil)
	return m
}

func (t Table) toMap(lastWins bool, path *fieldPath) (map[string]any, error) {
	m := make(map[string]any, len(t))
	for _, f := range t {
		p := fieldPath{parent: path, name: f.Name}
		if _, dup := m[f.Name]; dup && !lastWins {
			return nil, &FieldError{Path: p.String(), Err: ErrDuplicateKey}
		}
		v, err := plainValue(f.Value, lastWins, &p)
		if err != nil {
			return nil, err
		}
		m[f.Name] = v
	}
	return m, nil
}

// Slice converts the array to []any recursively, like Table.Map.
func (a Array) Slice() ([]any, error) {
	return a.toSlice(false, nil)
}

func (a Array) toSlice(lastWins bool, path *fieldPath) ([]any, error) {
	s := make([]any, len(a))
	for i, v := range a {
		pv, err := plainValue(v, lastWins, &fieldPath{parent: path, index: i, isElement: true})
		if err != nil {
			return nil, err
		}
		s[i] = pv
	}
	return s, nil
}

func plainValue(v any, lastWins bool, path *fieldPath) (any, error) {
	switch x := v.(type) {
	case Table:
		return x.toMap(lastWins, path)
	case Array:
		return x.toSlice(lastWins, path)
	case int8:
		return x != 0, nil
	}
	return v, nil
}

// fieldPath is the place of a value as a chain of frames on the stack of
// the walk, nil at the top. Its text is built only for an error: building
// it for every value would cost the number of values times the length of
// the names above them.
type fieldPath struct {
	parent    *fieldPath
	name      string
	index     int
	isElement bool
}

// String returns the path in the form of FieldError.Path.
func (p *fieldPath) String() string { return string(p.appendTo(nil)) }

func (p *fieldPath) appendTo(b []byte) []byte {
	if p == nil {
		return b
	}
	b = p.parent.appendTo(b)
	if p.isElement {
		b = append(b, '[')
		b = strconv.AppendInt(b, int64(p.index), 10)
		return append(b, ']')
	}
	if len(b) > 0 {
		b = append(b, '.')
	}
	return append(b, p.name...)
}

// Decode stores the table t in the struct (or map[string]T) pointed to by
// v. Struct fields are matched by the `blobmsg:"name"` tag, else by the
// field name; "-" skips a field, ",omitempty" only affects encoding.
//
// Supported destination types: string; bool (INT8); int8, int16, int32,
// int64 (from any integer wire type, with range check); float64
// (DOUBLE); structs and map[string]T (TABLE); slices (ARRAY); pointers to
// these; blobmsg.Table, blobmsg.Array and any (raw decoded value). Go int,
// uint types and float32 are not supported, so that value ranges are
// always explicit. Missing fields leave the destination unchanged.
func Decode(t Table, v any, opts MapOptions) error {
	rv := reflect.ValueOf(v)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return fmt.Errorf("%w: Decode needs a non-nil pointer", ErrTypeMismatch)
	}
	return decodeInto(rv.Elem(), t, opts, nil)
}

// UnmarshalInto decodes the blobmsg table data b (see Unmarshal) and
// stores it in v with Decode and default (strict) options.
func UnmarshalInto(b []byte, v any) error {
	t, err := Unmarshal(b)
	if err != nil {
		return err
	}
	return Decode(t, v, MapOptions{})
}

var tableType = reflect.TypeFor[Table]()
var arrayType = reflect.TypeFor[Array]()

func mismatch(path *fieldPath, wire any, dst reflect.Type) error {
	return &FieldError{Path: path.String(), Err: fmt.Errorf("%w: cannot store %s in %s", ErrTypeMismatch, wireName(wire), dst)}
}

func wireName(v any) string {
	switch v.(type) {
	case nil:
		return "unspec"
	case Table:
		return "table"
	case Array:
		return "array"
	case string:
		return "string"
	case int8:
		return "int8"
	case int16:
		return "int16"
	case int32:
		return "int32"
	case int64:
		return "int64"
	case float64:
		return "double"
	}
	return fmt.Sprintf("%T", v)
}

func decodeInto(dst reflect.Value, src any, opts MapOptions, path *fieldPath) error {
	// Raw destinations.
	switch dst.Type() {
	case tableType:
		t, ok := src.(Table)
		if !ok {
			return mismatch(path, src, dst.Type())
		}
		dst.Set(reflect.ValueOf(t))
		return nil
	case arrayType:
		a, ok := src.(Array)
		if !ok {
			return mismatch(path, src, dst.Type())
		}
		dst.Set(reflect.ValueOf(a))
		return nil
	}

	switch dst.Kind() {
	case reflect.Interface:
		if dst.NumMethod() != 0 {
			return mismatch(path, src, dst.Type())
		}
		if src == nil {
			dst.Set(reflect.Zero(dst.Type()))
		} else {
			dst.Set(reflect.ValueOf(src))
		}
		return nil
	case reflect.Pointer:
		if src == nil {
			dst.Set(reflect.Zero(dst.Type()))
			return nil
		}
		// A chain has its own limit, as in indirect: a self-referential
		// pointer type would allocate forever.
		for hops := 0; dst.Kind() == reflect.Pointer; hops++ {
			if hops == DefaultMaxDepth {
				return &FieldError{Path: path.String(), Err: ErrTooDeep}
			}
			if dst.IsNil() {
				dst.Set(reflect.New(dst.Type().Elem()))
			}
			dst = dst.Elem()
		}
		return decodeInto(dst, src, opts, path)
	case reflect.String:
		s, ok := src.(string)
		if !ok {
			return mismatch(path, src, dst.Type())
		}
		dst.SetString(s)
		return nil
	case reflect.Bool:
		n, ok := src.(int8)
		if !ok {
			return mismatch(path, src, dst.Type())
		}
		dst.SetBool(n != 0)
		return nil
	case reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n, ok := asInt(src)
		if !ok {
			return mismatch(path, src, dst.Type())
		}
		if dst.OverflowInt(n) {
			return &FieldError{Path: path.String(), Err: fmt.Errorf("%w: value does not fit %s", ErrOverflow, dst.Type())}
		}
		dst.SetInt(n)
		return nil
	case reflect.Float64:
		f, ok := src.(float64)
		if !ok {
			return mismatch(path, src, dst.Type())
		}
		dst.SetFloat(f)
		return nil
	case reflect.Slice:
		a, ok := src.(Array)
		if !ok {
			return mismatch(path, src, dst.Type())
		}
		// An element of a few bytes on the wire may be large in Go, so
		// beyond sliceReserve the slice grows as the elements decode.
		reserve := len(a)
		if size := int(dst.Type().Elem().Size()); size > 0 {
			reserve = min(reserve, max(1, sliceReserve/size))
		}
		s := reflect.New(dst.Type()).Elem()
		s.Set(reflect.MakeSlice(dst.Type(), 0, reserve))
		for i, e := range a {
			s.Grow(1)
			s.SetLen(i + 1)
			if err := decodeInto(s.Index(i), e, opts, &fieldPath{parent: path, index: i, isElement: true}); err != nil {
				return err
			}
		}
		dst.Set(s)
		return nil
	case reflect.Map:
		if dst.Type().Key().Kind() != reflect.String {
			return mismatch(path, src, dst.Type())
		}
		t, ok := src.(Table)
		if !ok {
			return mismatch(path, src, dst.Type())
		}
		m := reflect.MakeMapWithSize(dst.Type(), len(t))
		seen := make(map[string]bool, len(t))
		lastIndexByName := lastOccurrenceIndexes(t, opts.LastWins)
		for i, f := range t {
			if lastIndexByName != nil && lastIndexByName[f.Name] != i {
				continue
			}
			p := fieldPath{parent: path, name: f.Name}
			if seen[f.Name] && !opts.LastWins {
				return &FieldError{Path: p.String(), Err: ErrDuplicateKey}
			}
			seen[f.Name] = true
			ev := reflect.New(dst.Type().Elem()).Elem()
			if err := decodeInto(ev, f.Value, opts, &p); err != nil {
				return err
			}
			m.SetMapIndex(reflect.ValueOf(f.Name).Convert(dst.Type().Key()), ev)
		}
		dst.Set(m)
		return nil
	case reflect.Struct:
		t, ok := src.(Table)
		if !ok {
			return mismatch(path, src, dst.Type())
		}
		info, err := structInfo(dst.Type())
		if err != nil {
			return &FieldError{Path: path.String(), Err: err}
		}
		seen := make(map[string]bool, len(t))
		lastIndexByName := lastOccurrenceIndexes(t, opts.LastWins)
		for i, f := range t {
			if lastIndexByName != nil && lastIndexByName[f.Name] != i {
				continue
			}
			p := fieldPath{parent: path, name: f.Name}
			if seen[f.Name] && !opts.LastWins {
				return &FieldError{Path: p.String(), Err: ErrDuplicateKey}
			}
			seen[f.Name] = true
			idx, ok := info.byName[f.Name]
			if !ok {
				if opts.DisallowUnknownFields {
					return &FieldError{Path: p.String(), Err: ErrUnknownField}
				}
				continue
			}
			if err := decodeInto(dst.FieldByIndex(info.fields[idx].index), f.Value, opts, &p); err != nil {
				return err
			}
		}
		return nil
	}
	return &FieldError{Path: path.String(), Err: fmt.Errorf("%w: unsupported destination type %s", ErrTypeMismatch, dst.Type())}
}

// sliceReserve is the most memory, in bytes, reserved for a decoded slice
// before its first element.
const sliceReserve = 64 << 10

// lastOccurrenceIndexes returns nil unless isLastWins, so strict decoding
// keeps its duplicate detection.
func lastOccurrenceIndexes(t Table, isLastWins bool) map[string]int {
	if !isLastWins {
		return nil
	}
	last := make(map[string]int, len(t))
	for i, f := range t {
		last[f.Name] = i
	}
	return last
}

type fieldInfo struct {
	name      string
	index     []int
	omitEmpty bool
}

type structFields struct {
	fields []fieldInfo
	byName map[string]int
}

var structCache sync.Map // reflect.Type -> *structFields or error

func structInfo(t reflect.Type) (*structFields, error) {
	if v, ok := structCache.Load(t); ok {
		if err, isErr := v.(error); isErr {
			return nil, err
		}
		return v.(*structFields), nil
	}
	sf := &structFields{byName: map[string]int{}}
	var err error
	for f := range t.Fields() {
		if !f.IsExported() {
			continue
		}
		tag := f.Tag.Get("blobmsg")
		if tag == "-" {
			continue
		}
		name, rest, _ := strings.Cut(tag, ",")
		if name == "" {
			name = f.Name
		}
		if _, dup := sf.byName[name]; dup {
			err = fmt.Errorf("%w: struct %s maps %q twice", ErrDuplicateKey, t, name)
			break
		}
		if e := checkFieldType(f.Type, map[reflect.Type]bool{}); e != nil {
			err = fmt.Errorf("struct %s field %s: %w", t, f.Name, e)
			break
		}
		sf.byName[name] = len(sf.fields)
		sf.fields = append(sf.fields, fieldInfo{name: name, index: f.Index, omitEmpty: rest == "omitempty"})
	}
	if err != nil {
		structCache.Store(t, err)
		return nil, err
	}
	structCache.Store(t, sf)
	return sf, nil
}

// checkFieldType rejects types without an explicit wire mapping. A type
// already on the walk is accepted: recursive types are valid on the wire.
func checkFieldType(t reflect.Type, visited map[reflect.Type]bool) error {
	switch t {
	case tableType, arrayType:
		return nil
	}
	if visited[t] {
		return nil
	}
	visited[t] = true
	switch t.Kind() {
	case reflect.Int, reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr, reflect.Float32:
		return fmt.Errorf("%w: %s has no explicit wire type (use int8/16/32/64 or float64)", ErrTypeMismatch, t)
	case reflect.Pointer, reflect.Slice:
		return checkFieldType(t.Elem(), visited)
	case reflect.Map:
		if t.Key().Kind() != reflect.String {
			return fmt.Errorf("%w: map key %s", ErrTypeMismatch, t.Key())
		}
		return checkFieldType(t.Elem(), visited)
	case reflect.Chan, reflect.Func, reflect.Complex64, reflect.Complex128, reflect.UnsafePointer, reflect.Array:
		return fmt.Errorf("%w: unsupported type %s", ErrTypeMismatch, t)
	}
	return nil
}

// Encode converts a struct (or pointer to one) to a Table using the same
// field rules as Decode. Fields tagged ",omitempty" are left out when
// they hold their zero value. Nesting deeper than DefaultMaxDepth, as in
// a value that refers to itself, is ErrTooDeep.
func Encode(v any) (Table, error) {
	rv := reflect.ValueOf(v)
	if !rv.IsValid() {
		return nil, fmt.Errorf("%w: Encode needs a struct, got nil", ErrTypeMismatch)
	}
	rv, err := indirect(rv)
	if err != nil {
		return nil, err
	}
	if rv.Kind() == reflect.Pointer {
		return Table{}, nil
	}
	if rv.Kind() != reflect.Struct {
		return nil, fmt.Errorf("%w: Encode needs a struct, got %s", ErrTypeMismatch, rv.Type())
	}
	out, err := encodeValue(rv, nil, 1)
	if err != nil {
		return nil, err
	}
	return out.(Table), nil
}

// encodeValue converts v; depth is the nesting level v has if it is a
// struct, slice or map.
func encodeValue(v reflect.Value, path *fieldPath, depth int) (any, error) {
	switch v.Type() {
	case tableType, arrayType:
		return v.Interface(), nil
	}
	switch v.Kind() {
	case reflect.Struct, reflect.Slice, reflect.Map:
		if depth > DefaultMaxDepth {
			return nil, &FieldError{Path: path.String(), Err: ErrTooDeep}
		}
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if v.IsNil() {
			return nil, nil
		}
		if v.Kind() == reflect.Interface {
			return v.Interface(), nil
		}
		elem, err := indirect(v)
		if err != nil {
			return nil, &FieldError{Path: path.String(), Err: err}
		}
		if elem.Kind() == reflect.Pointer {
			return nil, nil
		}
		return encodeValue(elem, path, depth)
	case reflect.String:
		return v.String(), nil
	case reflect.Bool:
		return v.Bool(), nil
	case reflect.Int8:
		return int8(v.Int()), nil
	case reflect.Int16:
		return int16(v.Int()), nil
	case reflect.Int32:
		return int32(v.Int()), nil
	case reflect.Int64:
		return v.Int(), nil
	case reflect.Float64:
		return v.Float(), nil
	case reflect.Slice:
		a := make(Array, v.Len())
		for i := range a {
			e, err := encodeValue(v.Index(i), &fieldPath{parent: path, index: i, isElement: true}, depth+1)
			if err != nil {
				return nil, err
			}
			a[i] = e
		}
		return a, nil
	case reflect.Map:
		if v.Type().Key().Kind() != reflect.String {
			break
		}
		keys := v.MapKeys()
		names := make([]string, len(keys))
		for i, k := range keys {
			names[i] = k.String()
		}
		slices.Sort(names)
		t := make(Table, 0, len(names))
		for _, n := range names {
			e, err := encodeValue(v.MapIndex(reflect.ValueOf(n).Convert(v.Type().Key())), &fieldPath{parent: path, name: n}, depth+1)
			if err != nil {
				return nil, err
			}
			t = append(t, Field{Name: n, Value: e})
		}
		return t, nil
	case reflect.Struct:
		info, err := structInfo(v.Type())
		if err != nil {
			return nil, &FieldError{Path: path.String(), Err: err}
		}
		t := make(Table, 0, len(info.fields))
		for _, f := range info.fields {
			fv := v.FieldByIndex(f.index)
			if f.omitEmpty && fv.IsZero() {
				continue
			}
			e, err := encodeValue(fv, &fieldPath{parent: path, name: f.name}, depth+1)
			if err != nil {
				return nil, err
			}
			t = append(t, Field{Name: f.name, Value: e})
		}
		return t, nil
	}
	return nil, &FieldError{Path: path.String(), Err: fmt.Errorf("%w: unsupported type %s", ErrTypeMismatch, v.Type())}
}

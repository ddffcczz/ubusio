package blobmsg

import (
	"errors"
	"math"
	"reflect"
	"strings"
	"testing"
)

type inner struct {
	Name string `blobmsg:"name"`
	Up   bool   `blobmsg:"up"`
}

type outer struct {
	S     string           `blobmsg:"s"`
	I8    int8             `blobmsg:"i8"`
	I16   int16            `blobmsg:"i16"`
	I32   int32            `blobmsg:"i32"`
	I64   int64            `blobmsg:"i64"`
	F     float64          `blobmsg:"f"`
	B     bool             `blobmsg:"b"`
	In    inner            `blobmsg:"in"`
	Ptr   *inner           `blobmsg:"ptr"`
	List  []int32          `blobmsg:"list"`
	Objs  []inner          `blobmsg:"objs"`
	M     map[string]int64 `blobmsg:"m"`
	Raw   Table            `blobmsg:"raw"`
	Any   any              `blobmsg:"any"`
	Opt   string           `blobmsg:"opt,omitempty"`
	Skip  string           `blobmsg:"-"`
	Plain string
	priv  int //nolint:unused // unexported fields must be skipped
}

func TestStructRoundTrip(t *testing.T) {
	in := outer{
		S: "x", I8: -8, I16: -16, I32: math.MinInt32, I64: math.MaxInt64, F: 1.25, B: true,
		In: inner{"eth0", true}, Ptr: &inner{"lo", false},
		List: []int32{1, 2}, Objs: []inner{{"a", true}},
		M:   map[string]int64{"k": 1 << 40},
		Raw: Table{{Name: "z", Value: "raw"}}, Any: "any",
		Skip: "skipped", Plain: "plain",
	}
	b, err := Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	tb, err := Unmarshal(b)
	if err != nil {
		t.Fatal(err)
	}
	if _, has := tb.Get("opt"); has {
		t.Fatal("omitempty field encoded")
	}
	if _, has := tb.Get("Skip"); has {
		t.Fatal("skipped field encoded")
	}
	var out outer
	if err := Decode(tb, &out, MapOptions{}); err != nil {
		t.Fatal(err)
	}
	in.Skip = ""
	if !reflect.DeepEqual(in, out) {
		t.Fatalf("round trip:\n got %+v\nwant %+v", out, in)
	}
}

func TestDecodeWidening(t *testing.T) {
	var v struct {
		A int64 `blobmsg:"a"`
		B int32 `blobmsg:"b"`
		C int16 `blobmsg:"c"`
	}
	tb := Table{{"a", int8(-1)}, {"b", int16(300)}, {"c", int64(-5)}}
	if err := Decode(tb, &v, MapOptions{}); err != nil {
		t.Fatal(err)
	}
	if v.A != -1 || v.B != 300 || v.C != -5 {
		t.Fatalf("%+v", v)
	}
}

func TestStructDecodeErrors(t *testing.T) {
	type s8 struct {
		V int8 `blobmsg:"v"`
	}
	type s32 struct {
		V int32 `blobmsg:"v"`
	}
	type sstr struct {
		V string `blobmsg:"v"`
	}
	type sbool struct {
		V bool `blobmsg:"v"`
	}
	type sint struct {
		V int `blobmsg:"v"`
	}
	type suint struct {
		V uint32 `blobmsg:"v"`
	}
	type sf32 struct {
		V float32 `blobmsg:"v"`
	}
	type snested struct {
		In struct {
			L []int16 `blobmsg:"l"`
		} `blobmsg:"in"`
	}
	cases := []struct {
		name string
		tb   Table
		dst  any
		want error
	}{
		{"overflow-int8", Table{{"v", int32(200)}}, &s8{}, ErrOverflow},
		{"overflow-int32", Table{{"v", int64(math.MaxInt32 + 1)}}, &s32{}, ErrOverflow},
		{"string-from-int", Table{{"v", int32(1)}}, &sstr{}, ErrTypeMismatch},
		{"bool-from-int32", Table{{"v", int32(1)}}, &sbool{}, ErrTypeMismatch},
		{"int-forbidden", Table{{"v", int32(1)}}, &sint{}, ErrTypeMismatch},
		{"uint-forbidden", Table{{"v", int32(1)}}, &suint{}, ErrTypeMismatch},
		{"float32-forbidden", Table{{"v", 1.0}}, &sf32{}, ErrTypeMismatch},
		{"duplicate", Table{{"v", "a"}, {"v", "b"}}, &sstr{}, ErrDuplicateKey},
		{"nested-overflow", Table{{"in", Table{{"l", Array{int32(1), int32(70000)}}}}}, &snested{}, ErrOverflow},
		{"table-for-array", Table{{"in", Table{{"l", Table{}}}}}, &snested{}, ErrTypeMismatch},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := Decode(c.tb, c.dst, MapOptions{})
			if !errors.Is(err, c.want) {
				t.Fatalf("got %v want %v", err, c.want)
			}
		})
	}
	var fe *FieldError
	err := Decode(Table{{"in", Table{{"l", Array{int32(1), int32(70000)}}}}}, &snested{}, MapOptions{})
	if !errors.As(err, &fe) || fe.Path != "in.l[1]" {
		t.Fatalf("path: %v", err)
	}
	if strings.Contains(err.Error(), "70000") {
		t.Fatal("error contains the value")
	}
	if err := Decode(Table{}, outer{}, MapOptions{}); !errors.Is(err, ErrTypeMismatch) {
		t.Fatalf("non-pointer: %v", err)
	}
}

func TestDecodeOptions(t *testing.T) {
	var v struct {
		V string `blobmsg:"v"`
	}
	tb := Table{{"v", "a"}, {"v", "b"}, {"extra", int32(1)}}
	if err := Decode(tb, &v, MapOptions{LastWins: true}); err != nil || v.V != "b" {
		t.Fatalf("last wins: %q %v", v.V, err)
	}
	if err := Decode(tb, &v, MapOptions{LastWins: true, DisallowUnknownFields: true}); !errors.Is(err, ErrUnknownField) {
		t.Fatalf("unknown field: %v", err)
	}
	m := map[string]string{}
	if err := Decode(Table{{"a", "1"}, {"a", "2"}}, &m, MapOptions{}); !errors.Is(err, ErrDuplicateKey) {
		t.Fatalf("map duplicate: %v", err)
	}
}

func TestEncodeStructErrors(t *testing.T) {
	type bad struct {
		V int `blobmsg:"v"`
	}
	if _, err := Marshal(bad{1}); !errors.Is(err, ErrTypeMismatch) {
		t.Fatalf("int field: %v", err)
	}
	type dup struct {
		A string `blobmsg:"x"`
		B string `blobmsg:"x"`
	}
	if _, err := Encode(dup{}); !errors.Is(err, ErrDuplicateKey) {
		t.Fatalf("duplicate tag: %v", err)
	}
	if _, err := Encode(42); !errors.Is(err, ErrTypeMismatch) {
		t.Fatalf("non-struct: %v", err)
	}
	if tb, err := Encode((*inner)(nil)); err != nil || len(tb) != 0 {
		t.Fatalf("nil pointer: %v %v", tb, err)
	}
}

// TestUnalignedInput decodes from buffers at every offset modulo 8, as
// can happen on 32-bit ARM where int64 values need 8-byte alignment for
// direct loads. The decoder reads through encoding/binary only.
func TestUnalignedInput(t *testing.T) {
	src, _ := Marshal(Table{{"a", int64(-2)}, {"b", 0.5}, {"c", int16(7)}, {"d", Table{{"e", int64(math.MinInt64)}}}})
	want, _ := Unmarshal(src)
	for off := 0; off < 8; off++ {
		buf := make([]byte, off+len(src))
		copy(buf[off:], src)
		got, err := Unmarshal(buf[off:])
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("offset %d: %v %v", off, got, err)
		}
	}
}

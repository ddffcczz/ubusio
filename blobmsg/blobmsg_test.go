package blobmsg

import (
	"bytes"
	"encoding/hex"
	"errors"
	"math"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

func unhex(t testing.TB, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(strings.Join(strings.Fields(s), ""))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// Golden vectors written from the wire format description. Each entry is
// a single-field table.
var golden = []struct {
	name string
	in   Table
	hex  string
}{
	{"int32", Table{{"a", int32(1)}},
		"8500000c 00016100 00000001"},
	{"int32-negative", Table{{"a", int32(-2)}},
		"8500000c 00016100 fffffffe"},
	{"int64", Table{{"a", int64(-1)}},
		"84000010 00016100 ffffffff ffffffff"},
	{"int16", Table{{"a", int16(0x1234)}},
		"8600000a 00016100 12340000"},
	{"int8", Table{{"a", int8(-1)}},
		"87000009 00016100 ff000000"},
	{"bool", Table{{"b", true}},
		"87000009 00016200 01000000"},
	{"string", Table{{"s", "hi"}},
		"8300000b 00017300 68690000"},
	{"empty-string", Table{{"s", ""}},
		"83000009 00017300 00000000"},
	{"double", Table{{"d", 1.5}},
		"88000010 00016400 3ff80000 00000000"},
	{"unspec", Table{{"u", nil}},
		"80000008 00017500"},
	{"long-name", Table{{"abcd", int32(7)}},
		"85000010 00046162 63640000 00000007"},
	{"array", Table{{"l", Array{int32(1), "x"}}},
		"81000020 00016c00 8500000c 00000000 00000001 8300000a 00000000 78000000"},
	{"table", Table{{"t", Table{{"x", int8(0)}}}},
		"82000014 00017400 87000009 00017800 00000000"},
	{"empty-table", Table{{"t", Table{}}},
		"82000008 00017400"},
}

func TestGoldenEncode(t *testing.T) {
	for _, g := range golden {
		t.Run(g.name, func(t *testing.T) {
			got, err := Marshal(g.in)
			if err != nil {
				t.Fatal(err)
			}
			want := unhex(t, g.hex)
			if !bytes.Equal(got, want) {
				t.Fatalf("encode:\n got %x\nwant %x", got, want)
			}
		})
	}
}

func TestGoldenDecode(t *testing.T) {
	for _, g := range golden {
		t.Run(g.name, func(t *testing.T) {
			got, err := Unmarshal(unhex(t, g.hex))
			if err != nil {
				t.Fatal(err)
			}
			want := g.in
			if g.name == "bool" {
				want = Table{{"b", int8(1)}}
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("decode:\n got %#v\nwant %#v", got, want)
			}
		})
	}
}

func TestGoMapping(t *testing.T) {
	cases := []struct {
		in   any
		want any
	}{
		{int(5), int32(5)},
		{int(math.MaxInt32), int32(math.MaxInt32)},
		{int(math.MinInt32), int32(math.MinInt32)},
		{int64(5), int64(5)},
		{uint8(200), int32(200)},
		{uint32(math.MaxUint32), int64(math.MaxUint32)},
		{uint64(math.MaxInt64), int64(math.MaxInt64)},
		{false, int8(0)},
		{float32(0.5), 0.5},
		{[]string{"a", "b"}, Array{"a", "b"}},
		{[]int{1, -1}, Array{int32(1), int32(-1)}},
		{[]bool{true}, Array{int8(1)}},
		{map[string]any{"z": 1, "a": "x"}, Table{{"a", "x"}, {"z", int32(1)}}},
		{map[string]string{"k": "v"}, Table{{"k", "v"}}},
		{[]any{nil, 1.0}, Array{nil, 1.0}},
	}
	if strconv.IntSize == 64 {
		big := int64(math.MaxInt32) + 1
		small := int64(math.MinInt32) - 1
		cases = append(cases, []struct {
			in   any
			want any
		}{
			{int(big), big},
			{int(small), small},
			{[]int{1, int(big)}, Array{int32(1), big}},
		}...)
	}
	for _, c := range cases {
		b, err := Marshal(Table{{"v", c.in}})
		if err != nil {
			t.Fatalf("%T: %v", c.in, err)
		}
		got, err := Unmarshal(b)
		if err != nil {
			t.Fatalf("%T: %v", c.in, err)
		}
		if v, _ := got.Get("v"); !reflect.DeepEqual(v, c.want) {
			t.Errorf("%T %v: got %#v want %#v", c.in, c.in, v, c.want)
		}
	}
}

func TestMarshalTopLevel(t *testing.T) {
	b, err := Marshal(nil)
	if err != nil || len(b) != 0 {
		t.Fatalf("nil: %x %v", b, err)
	}
	m := map[string]any{"b": 2, "a": 1}
	b1, err := Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	b2, _ := Marshal(Table{{"a", 1}, {"b", 2}})
	if !bytes.Equal(b1, b2) {
		t.Fatalf("map not encoded in key order")
	}
	if _, err := Marshal("x"); !errors.Is(err, ErrUnsupportedType) {
		t.Fatalf("string top level: %v", err)
	}
	if _, err := Marshal([]any{1}); !errors.Is(err, ErrUnsupportedType) {
		t.Fatalf("array top level: %v", err)
	}
}

func TestEncodeErrors(t *testing.T) {
	deep := any(1)
	for i := 0; i <= DefaultMaxDepth; i++ {
		deep = Table{{"n", deep}}
	}
	cases := []struct {
		name string
		in   any
		want error
	}{
		{"nul-string", Table{{"s", "a\x00b"}}, ErrNUL},
		{"nul-name", Table{{"a\x00", 1}}, ErrNUL},
		{"long-name", Table{{strings.Repeat("n", MaxNameLen+1), 1}}, ErrNameTooLong},
		{"uint64", Table{{"u", uint64(math.MaxUint64)}}, ErrIntRange},
		{"chan", Table{{"c", make(chan int)}}, ErrUnsupportedType},
		{"bytes", Table{{"c", []byte("x")}}, ErrUnsupportedType},
		{"nested-unsupported", map[string]any{"a": []any{complex64(1)}}, ErrUnsupportedType},
		{"too-deep", deep, ErrTooDeep},
		{"too-large", Table{{"s", strings.Repeat("x", 1<<24)}}, ErrTooLarge},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			dst := []byte{1, 2, 3}
			out, err := AppendTable(dst, c.in)
			if !errors.Is(err, c.want) {
				t.Fatalf("got %v want %v", err, c.want)
			}
			if !bytes.Equal(out, []byte{1, 2, 3}) {
				t.Fatalf("dst modified on error: %x", out)
			}
		})
	}
	if _, err := Marshal(Table{{"", 1}}); err == nil {
		t.Fatal("empty name accepted")
	}
}

func TestEncodeErrorHasNoPayload(t *testing.T) {
	_, err := Marshal(Table{{"secret-name", "secret\x00value"}})
	if err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatalf("error leaks payload: %v", err)
	}
}

func TestMaxDepthBoundary(t *testing.T) {
	v := any(int32(1))
	for i := 0; i < DefaultMaxDepth; i++ {
		v = Table{{"n", v}}
	}
	// DefaultMaxDepth tables in total, the top-level one included.
	b, err := Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Unmarshal(b); err != nil {
		t.Fatal(err)
	}
	d := Decoder{MaxDepth: DefaultMaxDepth - 1}
	if _, err := d.DecodeTable(b); !errors.Is(err, ErrMalformed) {
		t.Fatalf("depth limit not enforced: %v", err)
	}
}

func TestDecodeErrors(t *testing.T) {
	cases := []struct {
		name, hex string
	}{
		{"truncated-header", "850000"},
		{"length-below-header", "85000003"},
		{"length-beyond-buffer", "85000010 00016100 00000001"},
		{"int32-short", "8500000b 00016100 000000"},
		{"int32-long", "85000010 00016100 00000001 00000000"},
		{"int8-long", "8700000a 00016100 0100 0000"},
		{"int16-short", "86000009 00016100 01000000"},
		{"int64-short", "8400000c 00016100 00000001"},
		{"double-short", "8800000c 00016100 00000001"},
		{"string-no-nul", "8300000a 00017300 68690000"},
		{"string-empty-payload", "83000008 00017300"},
		{"string-embedded-nul", "8300000b 00017300 00690000"},
		{"name-no-nul", "85000010 00016161 00000000 00000001"},
		{"name-embedded-nul", "8500000c 00020061 00000001"},
		{"name-beyond-attr", "85000008 00106100"},
		{"name-header-short", "85000006 0001 0000"},
		{"table-element-unnamed", "8500000c 00000000 00000001"},
		{"non-extended-in-table", "05000008 00000001"},
		{"unknown-type", "89000008 00016100"},
		{"trailing-garbage", "8500000c 00016100 00000001 00"},
		{"nested-bad", "82000014 00017400 8500000c 00017800 000001"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Unmarshal(unhex(t, c.hex))
			if !errors.Is(err, ErrMalformed) {
				t.Fatalf("got %v, want ErrMalformed", err)
			}
			var de *DecodeError
			if !errors.As(err, &de) {
				t.Fatalf("not a DecodeError: %T", err)
			}
		})
	}
}

func TestDecodeLenient(t *testing.T) {
	// Missing padding after the final attribute is accepted.
	b := unhex(t, "8300000b 00017300 6869")
	b = append(b, 0)
	got, err := Unmarshal(b)
	if err != nil || !reflect.DeepEqual(got, Table{{"s", "hi"}}) {
		t.Fatalf("got %#v %v", got, err)
	}
	// Non-extended (unnamed, header-less) array elements are accepted.
	arr := unhex(t, "81000018 00016c00 05000008 00000002 07000005 01000000")
	got, err = Unmarshal(arr)
	if err != nil || !reflect.DeepEqual(got, Table{{"l", Array{int32(2), int8(1)}}}) {
		t.Fatalf("got %#v %v", got, err)
	}
	// Named array elements: names are ignored.
	var d Decoder
	a, err := d.DecodeArray(unhex(t, "8500000c 00016100 00000003"))
	if err != nil || !reflect.DeepEqual(a, Array{int32(3)}) {
		t.Fatalf("got %#v %v", a, err)
	}
	// Unspec payload is ignored.
	got, err = Unmarshal(unhex(t, "8000000c 00017500 deadbeef"))
	if err != nil || !reflect.DeepEqual(got, Table{{"u", nil}}) {
		t.Fatalf("got %#v %v", got, err)
	}
	// Empty input is an empty table.
	got, err = Unmarshal(nil)
	if err != nil || got == nil || len(got) != 0 {
		t.Fatalf("got %#v %v", got, err)
	}
}

func TestDecodeErrorOffsetAndNoPayload(t *testing.T) {
	b := unhex(t, "8300000f 00017300 73656372 65740000 8500000b 00017800 000001")
	_, err := Unmarshal(b)
	var de *DecodeError
	if !errors.As(err, &de) {
		t.Fatalf("got %v", err)
	}
	if de.Offset != 16 {
		t.Fatalf("offset %d want 16", de.Offset)
	}
	if strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "x") && strings.Contains(err.Error(), "\"x\"") {
		t.Fatalf("error leaks payload: %v", err)
	}
}

func TestDecodeSizeLimit(t *testing.T) {
	b, _ := Marshal(Table{{"s", strings.Repeat("x", 100)}})
	d := Decoder{MaxSize: 64}
	if _, err := d.DecodeTable(b); !errors.Is(err, ErrMalformed) {
		t.Fatalf("size limit not enforced: %v", err)
	}
	d.MaxSize = len(b)
	if _, err := d.DecodeTable(b); err != nil {
		t.Fatal(err)
	}
}

func TestDecodeValue(t *testing.T) {
	b, _ := AppendValue(nil, "n", int16(3))
	var d Decoder
	name, v, err := d.DecodeValue(b)
	if err != nil || name != "n" || v != int16(3) {
		t.Fatalf("%q %#v %v", name, v, err)
	}
	if _, _, err := d.DecodeValue(append(b, b...)); !errors.Is(err, ErrMalformed) {
		t.Fatalf("trailing data accepted: %v", err)
	}
	b, _ = AppendValue(nil, "", "x")
	name, v, err = d.DecodeValue(b)
	if err != nil || name != "" || v != "x" {
		t.Fatalf("%q %#v %v", name, v, err)
	}
}

func TestTableAccessors(t *testing.T) {
	tb := Table{
		{"s", "a"}, {"s", "b"},
		{"i8", int8(2)}, {"i16", int16(-3)}, {"i64", int64(1 << 40)},
		{"f", 2.5}, {"t", Table{{"x", "y"}}}, {"l", Array{int8(0)}},
	}
	if s, ok := tb.String("s"); !ok || s != "b" {
		t.Errorf("String: %q %v", s, ok)
	}
	if n, ok := tb.Int("i16"); !ok || n != -3 {
		t.Errorf("Int: %d %v", n, ok)
	}
	if n, ok := tb.Int("i64"); !ok || n != 1<<40 {
		t.Errorf("Int64: %d %v", n, ok)
	}
	if b, ok := tb.Bool("i8"); !ok || !b {
		t.Errorf("Bool: %v %v", b, ok)
	}
	if _, ok := tb.Bool("s"); ok {
		t.Errorf("Bool on string")
	}
	if f, ok := tb.Float("f"); !ok || f != 2.5 {
		t.Errorf("Float: %v %v", f, ok)
	}
	if n, ok := tb.Table("t"); !ok || len(n) != 1 {
		t.Errorf("Table: %v %v", n, ok)
	}
	if a, ok := tb.Array("l"); !ok || len(a) != 1 {
		t.Errorf("Array: %v %v", a, ok)
	}
	if _, ok := tb.Get("missing"); ok {
		t.Errorf("Get missing")
	}
	if _, err := tb.Map(); !errors.Is(err, ErrDuplicateKey) {
		t.Errorf("strict Map accepted duplicate: %v", err)
	}
	m := tb.MapLastWins()
	want := map[string]any{
		"s": "b", "i8": true, "i16": int16(-3), "i64": int64(1 << 40), "f": 2.5,
		"t": map[string]any{"x": "y"}, "l": []any{false},
	}
	if !reflect.DeepEqual(m, want) {
		t.Errorf("Map:\n got %#v\nwant %#v", m, want)
	}
}

func TestTypeString(t *testing.T) {
	if TypeDouble.String() != "double" || Type(42).String() != "type(42)" || TypeBool != TypeInt8 {
		t.Fatal("type names")
	}
}

func BenchmarkMarshal(b *testing.B) {
	v := Table{{"name", "eth0"}, {"up", true}, {"mtu", 1500}, {"stats", Table{{"rx", int64(1 << 40)}, {"tx", int64(1 << 41)}}}, {"addrs", []string{"10.0.0.1", "fe80::1"}}}
	b.ReportAllocs()
	var buf []byte
	for i := 0; i < b.N; i++ {
		buf, _ = AppendTable(buf[:0], v)
	}
}

func BenchmarkUnmarshal(b *testing.B) {
	v := Table{{"name", "eth0"}, {"up", true}, {"mtu", 1500}, {"stats", Table{{"rx", int64(1 << 40)}, {"tx", int64(1 << 41)}}}, {"addrs", []string{"10.0.0.1", "fe80::1"}}}
	buf, _ := Marshal(v)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := Unmarshal(buf); err != nil {
			b.Fatal(err)
		}
	}
}

type namedInt32Map map[string]int32
type namedInt16Slice []int16
type namedLevel int8

func TestMarshalReflectedContainers(t *testing.T) {
	ref := func(v any) []byte {
		b, err := Marshal(map[string]any{"k": v})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	cases := []struct {
		name string
		got  any
		want any
	}{
		{"map int32", map[string]int32{"a": 1, "b": 2}, map[string]any{"a": int32(1), "b": int32(2)}},
		{"slice int16", []int16{1, 2}, []any{int16(1), int16(2)}},
		{"named map", namedInt32Map{"a": 1}, map[string]any{"a": int32(1)}},
		{"named slice", namedInt16Slice{3}, []any{int16(3)}},
		{"array", [2]int8{1, 2}, []any{true, true}},
		{"named scalar elems", []namedLevel{4}, []any{true}},
		{"map of slices", map[string][]int16{"a": {1}}, map[string]any{"a": []any{int16(1)}}},
		{"slice of maps", []map[string]int32{{"a": 1}}, []any{map[string]any{"a": int32(1)}}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tab, err := Unmarshal(ref(c.got))
			if err != nil {
				t.Fatal(err)
			}
			m, err := tab.Map()
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(m["k"], c.want) {
				t.Fatalf("got %#v want %#v", m["k"], c.want)
			}
		})
	}
	if _, err := Marshal(namedInt32Map{"a": 1}); err != nil {
		t.Fatalf("top-level named map: %v", err)
	}
	if _, err := Marshal(map[string]int32{"a": 1}); err != nil {
		t.Fatalf("top-level map: %v", err)
	}
	if _, err := Marshal(map[string]any{"k": []chan int{nil}}); !errors.Is(err, ErrUnsupportedType) {
		t.Fatalf("unsupported element: %v", err)
	}
}

func TestDecodeIntoReflectedContainerTypes(t *testing.T) {
	b, err := Marshal(map[string]any{"m": map[string]int32{"a": 1}, "s": []int16{2}})
	if err != nil {
		t.Fatal(err)
	}
	var out struct {
		M namedInt32Map   `blobmsg:"m"`
		S namedInt16Slice `blobmsg:"s"`
	}
	if err := UnmarshalInto(b, &out); err != nil || out.M["a"] != 1 || out.S[0] != 2 {
		t.Fatalf("%+v %v", out, err)
	}
}

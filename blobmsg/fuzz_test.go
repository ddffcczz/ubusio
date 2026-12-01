package blobmsg

import (
	"bytes"
	"math"
	"testing"
)

// FuzzBlobmsgDecode checks that decoding never panics and that whatever
// decodes successfully re-encodes to a stable canonical form.
func FuzzBlobmsgDecode(f *testing.F) {
	for _, g := range golden {
		b, err := Marshal(g.in)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Add([]byte{})
	f.Add([]byte{0x81, 0, 0, 0x14, 0, 1, 'l', 0, 5, 0, 0, 8, 0, 0, 0, 2, 7, 0, 0, 5, 1, 0, 0, 0})

	f.Fuzz(func(t *testing.T, in []byte) {
		v1, err := Unmarshal(in)
		if err != nil {
			return
		}
		var d Decoder
		_, _ = d.DecodeArray(in)
		_, _, _ = d.DecodeValue(in)
		_, _ = v1.Map()
		_ = v1.MapLastWins()

		enc1, err := Marshal(v1)
		if err != nil {
			t.Fatalf("re-encode of decoded value failed: %v", err)
		}
		v2, err := Unmarshal(enc1)
		if err != nil {
			t.Fatalf("decode of re-encoded value failed: %v", err)
		}
		enc2, err := Marshal(v2)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(enc1, enc2) {
			t.Fatalf("encoding not stable:\n%x\n%x", enc1, enc2)
		}
		if len(enc1) > len(in)+len(in)/2+64 {
			// Canonical form adds at most a name header to unnamed,
			// non-extended array elements.
			t.Fatalf("canonical form grew from %d to %d bytes", len(in), len(enc1))
		}
	})
}

// FuzzBlobmsgRoundTrip encodes generated values and checks that decoding
// returns exactly what was encoded.
func FuzzBlobmsgRoundTrip(f *testing.F) {
	f.Add("name", "value", int64(1), 0.5, true, int16(2), int8(-1))
	f.Add("", "", int64(math.MinInt64), math.Inf(-1), false, int16(math.MinInt16), int8(127))
	f.Add("x", "\xff\xfe", int64(math.MaxInt32+1), math.NaN(), true, int16(0), int8(0))

	f.Fuzz(func(t *testing.T, name, s string, i int64, fl float64, b bool, i16 int16, i8 int8) {
		// Prefix the generated name so it never collides with fixed fields.
		name = "k" + name
		in := Table{
			{name, s},
			{"i", i},
			{"f", fl},
			{"b", b},
			{"i16", i16},
			{"i8", i8},
			{"t", Table{{name, Array{s, i, Table{{"deep", fl}}}}}},
		}
		enc, err := Marshal(in)
		if err != nil {
			// Only NUL bytes or oversized names may legitimately fail.
			if bytes.IndexByte([]byte(name+s), 0) >= 0 || len(name) > MaxNameLen {
				return
			}
			t.Fatalf("encode: %v", err)
		}
		out, err := Unmarshal(enc)
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		enc2, err := Marshal(out)
		if err != nil || !bytes.Equal(enc, enc2) {
			t.Fatalf("round trip mismatch: %v", err)
		}
		if got, _ := out.String(name); got != s {
			t.Fatalf("string mismatch")
		}
		if got, _ := out.Int("i"); got != i {
			t.Fatalf("int mismatch")
		}
		if got, _ := out.Bool("b"); got != b {
			t.Fatalf("bool mismatch")
		}
		got, _ := out.Float("f")
		if math.Float64bits(got) != math.Float64bits(fl) {
			t.Fatalf("double mismatch")
		}
	})
}

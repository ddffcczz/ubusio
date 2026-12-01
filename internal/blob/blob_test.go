package blob

import (
	"bytes"
	"errors"
	"testing"
)

func TestHeaderRoundTrip(t *testing.T) {
	b := make([]byte, 4)
	for _, c := range []struct {
		id  uint8
		ext bool
		n   int
	}{{0, false, 4}, {MaxID, true, MaxLen}, {3, false, 1234}, {1, true, 8}} {
		PutHeader(b, c.id, c.ext, c.n)
		id, ext, n := ParseHeader(b)
		if id != c.id || ext != c.ext || n != c.n {
			t.Fatalf("%+v -> %d %v %d", c, id, ext, n)
		}
	}
	PutHeader(b, 2, true, 0x10)
	if !bytes.Equal(b, []byte{0x82, 0, 0, 0x10}) {
		t.Fatalf("%x", b)
	}
}

func TestAppendAndWalk(t *testing.T) {
	var b []byte
	b, _ = Append(b, 1, false, []byte{0xaa})
	b, off := Begin(b)
	b, _ = Append(b, 2, false, []byte{1, 2, 3, 4})
	b, _ = End(b, off, 3, true)
	want := []byte{
		0x01, 0, 0, 5, 0xaa, 0, 0, 0,
		0x83, 0, 0, 12, 0x02, 0, 0, 8, 1, 2, 3, 4,
	}
	if !bytes.Equal(b, want) {
		t.Fatalf("got %x\nwant %x", b, want)
	}
	var got []Attr
	if err := Walk(b, func(a Attr) error { got = append(got, a); return nil }); err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].ID != 1 || !bytes.Equal(got[0].Data, []byte{0xaa}) || got[1].ID != 3 || !got[1].Extended || len(got[1].Data) != 8 {
		t.Fatalf("%+v", got)
	}
}

func TestNextErrors(t *testing.T) {
	if _, _, err := Next([]byte{0, 0}); !errors.Is(err, ErrTruncated) {
		t.Fatal(err)
	}
	if _, _, err := Next([]byte{0, 0, 0, 3}); !errors.Is(err, ErrBadLength) {
		t.Fatal(err)
	}
	if _, _, err := Next([]byte{0, 0, 0, 9, 1, 2, 3, 4}); !errors.Is(err, ErrTruncated) {
		t.Fatal(err)
	}
	// Missing final padding is tolerated.
	a, rest, err := Next([]byte{0, 0, 0, 5, 7})
	if err != nil || len(rest) != 0 || !bytes.Equal(a.Data, []byte{7}) {
		t.Fatal(a, rest, err)
	}
	// Data cannot be appended into the following bytes.
	b := []byte{0, 0, 0, 5, 7, 0, 0, 0, 1, 0, 0, 4}
	a, _, _ = Next(b)
	if cap(a.Data) != 1 {
		t.Fatalf("cap %d", cap(a.Data))
	}
}

func TestEndTooLarge(t *testing.T) {
	b, off := Begin(nil)
	b = append(b, make([]byte, MaxLen)...)
	if _, err := End(b, off, 1, false); !errors.Is(err, ErrTooLarge) {
		t.Fatal(err)
	}
}

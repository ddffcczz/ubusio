package blobmsg

import (
	"errors"
	"runtime"
	"testing"
)

// wide is large in Go and one small table on the wire.
type wide struct {
	_ [4096]byte
	N int32 `blobmsg:"n"`
}

// An array of small elements must not reserve the whole Go slice before
// its elements have proved to fit the element type.
func TestDecodeSliceAllocatesAsItDecodes(t *testing.T) {
	const elems = 20000
	b, err := Marshal(Table{{"a", make(Array, elems)}})
	if err != nil {
		t.Fatal(err)
	}
	tab, err := Unmarshal(b)
	if err != nil {
		t.Fatal(err)
	}
	var dst struct {
		A []wide `blobmsg:"a"`
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	err = Decode(tab, &dst, MapOptions{})
	runtime.ReadMemStats(&after)
	var fe *FieldError
	if !errors.As(err, &fe) || !errors.Is(err, ErrTypeMismatch) || fe.Path != "a[0]" {
		t.Fatalf("got %v", err)
	}
	// The whole slice would be 80 MiB.
	if n := after.TotalAlloc - before.TotalAlloc; n > 4<<20 {
		t.Errorf("allocated %d bytes", n)
	}
	if dst.A != nil {
		t.Errorf("destination changed: %d elements", len(dst.A))
	}
}

func TestDecodeLargeSlice(t *testing.T) {
	const elems = 100
	a := make(Array, elems)
	for i := range a {
		a[i] = Table{{"n", int32(i)}}
	}
	var dst struct {
		A []wide  `blobmsg:"a"`
		P []*wide `blobmsg:"p"`
		E []wide  `blobmsg:"e"`
	}
	if err := Decode(Table{{"a", a}, {"p", a}, {"e", Array{}}}, &dst, MapOptions{}); err != nil {
		t.Fatal(err)
	}
	if len(dst.A) != elems || len(dst.P) != elems || dst.E == nil || len(dst.E) != 0 {
		t.Fatalf("lengths %d, %d, %d", len(dst.A), len(dst.P), len(dst.E))
	}
	for i := range a {
		if dst.A[i].N != int32(i) || dst.P[i].N != int32(i) {
			t.Fatalf("element %d: %d, %d", i, dst.A[i].N, dst.P[i].N)
		}
	}
}

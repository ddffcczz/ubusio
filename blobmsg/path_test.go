package blobmsg

import (
	"errors"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

type pathInner struct {
	Name string `blobmsg:"name"`
	N    int8   `blobmsg:"n"`
}

type pathOuter struct {
	In   pathInner            `blobmsg:"in"`
	List []pathInner          `blobmsg:"list"`
	M    map[string]pathInner `blobmsg:"m"`
	Grid [][]int32            `blobmsg:"grid"`
}

type pathBad struct{ X int }

func TestFieldErrorPaths(t *testing.T) {
	dup := Table{{"a", int8(1)}, {"a", int8(2)}}
	mapErr := func(tab Table) func() error {
		return func() error { _, err := tab.Map(); return err }
	}
	decode := func(tab Table) func() error {
		return func() error {
			return Decode(tab, &pathOuter{}, MapOptions{DisallowUnknownFields: true})
		}
	}
	encode := func(v any) func() error {
		return func() error { _, err := Encode(v); return err }
	}
	node := &cycleNode{}
	node.Next = node
	m := cycleMap{}
	m["k"] = m
	s := cycleSlice{nil}
	s[0] = s
	var p cyclePointer
	p = &p

	for _, c := range []struct {
		path string
		want error
		run  func() error
	}{
		{"a", ErrDuplicateKey, mapErr(dup)},
		{"t.u.a", ErrDuplicateKey, mapErr(Table{{"t", Table{{"u", dup}}}})},
		{"t.l[1].a", ErrDuplicateKey, mapErr(Table{{"t", Table{{"l", Array{nil, dup}}}}})},
		{"l[0][2].a", ErrDuplicateKey, mapErr(Table{{"l", Array{Array{nil, nil, dup}}}})},
		// An empty name adds no separator.
		{"a", ErrDuplicateKey, mapErr(Table{{"", dup}})},
		{"t.a", ErrDuplicateKey, mapErr(Table{{"", Table{{"t", dup}}}})},
		{"[0].a", ErrDuplicateKey, func() error { _, err := Array{dup}.Slice(); return err }},

		{"in", ErrTypeMismatch, decode(Table{{"in", "x"}})},
		{"in.name", ErrTypeMismatch, decode(Table{{"in", Table{{"name", int8(1)}}}})},
		{"in.zz", ErrUnknownField, decode(Table{{"in", Table{{"zz", nil}}}})},
		{"in.n", ErrDuplicateKey, decode(Table{{"in", Table{{"n", int8(1)}, {"n", int8(1)}}}})},
		{"in.n", ErrOverflow, decode(Table{{"in", Table{{"n", int32(1000)}}}})},
		{"list[1].name", ErrTypeMismatch, decode(Table{{"list", Array{Table{}, Table{{"name", nil}}}}})},
		{"m.k.n", ErrTypeMismatch, decode(Table{{"m", Table{{"k", Table{{"n", "x"}}}}}})},
		{"m.k", ErrDuplicateKey, decode(Table{{"m", Table{{"k", Table{}}, {"k", Table{}}}}})},
		{"grid[1][0]", ErrTypeMismatch, decode(Table{{"grid", Array{Array{}, Array{"x"}}}})},

		{"Next" + strings.Repeat(".Next", DefaultMaxDepth-1), ErrTooDeep, encode(node)},
		{"M" + strings.Repeat(".k", DefaultMaxDepth-1), ErrTooDeep, encode(struct{ M cycleMap }{m})},
		{"S" + strings.Repeat("[0]", DefaultMaxDepth-1), ErrTooDeep, encode(struct{ S cycleSlice }{s})},
		{"P", ErrTooDeep, encode(struct{ P cyclePointer }{p})},
		{"L[1]", ErrTypeMismatch, encode(struct{ L []*pathBad }{[]*pathBad{nil, {}}})},
	} {
		err := c.run()
		var fe *FieldError
		if !errors.As(err, &fe) {
			t.Errorf("%s: %v is not a FieldError", c.path, err)
			continue
		}
		if fe.Path != c.path || !errors.Is(err, c.want) {
			t.Errorf("got path %q, error %v; want %q, %v", fe.Path, err, c.path, c.want)
		}
	}
}

type longMap map[string]longMap

// Field paths exist for errors only: without one, walking many fields
// under long names must not cost a copy of the path for each field.
func TestFieldPathsAreNotBuiltOnSuccess(t *testing.T) {
	const levels, leaves = 8, 1000
	long := strings.Repeat("n", 60000)
	leafMap := longMap{}
	for i := range leaves {
		leafMap[strconv.Itoa(i)] = nil
	}
	deep := leafMap
	for range levels {
		deep = longMap{long: deep}
	}
	src := struct{ M longMap }{deep}
	tab, err := Encode(src)
	if err != nil {
		t.Fatal(err)
	}
	for name, run := range map[string]func() error{
		"Map":    func() error { _, err := tab.Map(); return err },
		"Decode": func() error { return Decode(tab, &struct{ M longMap }{}, MapOptions{}) },
		"Encode": func() error { _, err := Encode(src); return err },
	} {
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		err := run()
		runtime.ReadMemStats(&after)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		// A path per leaf would be hundreds of megabytes.
		if n := after.TotalAlloc - before.TotalAlloc; n > 8<<20 {
			t.Errorf("%s allocated %d bytes", name, n)
		}
	}
}

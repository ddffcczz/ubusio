// Command apidiff prints the exported API of the package in the current
// directory, one item per line, so that two versions can be compared (see
// scripts/apidiff.sh). Stdlib only.
package main

import (
	"fmt"
	"go/ast"
	"go/build"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"os"
	"path/filepath"
	"sort"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "apidiff:", err)
		os.Exit(1)
	}
}

func run() error {
	bp, err := build.Default.ImportDir(".", 0)
	if err != nil {
		return err
	}
	fset := token.NewFileSet()
	var files []*ast.File
	for _, name := range bp.GoFiles {
		f, err := parser.ParseFile(fset, filepath.Join(bp.Dir, name), nil, 0)
		if err != nil {
			return err
		}
		files = append(files, f)
	}
	conf := types.Config{Importer: importer.ForCompiler(fset, "source", nil)}
	pkg, err := conf.Check(bp.Name, fset, files, nil)
	if err != nil {
		return err
	}
	qual := func(p *types.Package) string {
		if p == pkg {
			return ""
		}
		return p.Path()
	}
	str := func(t types.Type) string { return types.TypeString(t, qual) }
	var out []string
	add := func(format string, a ...any) { out = append(out, fmt.Sprintf(format, a...)) }
	for _, name := range pkg.Scope().Names() {
		obj := pkg.Scope().Lookup(name)
		if !obj.Exported() {
			continue
		}
		switch o := obj.(type) {
		case *types.Func:
			add("func %s %s", name, str(o.Type()))
		case *types.Const:
			add("const %s %s = %s", name, str(o.Type()), o.Val().ExactString())
		case *types.Var:
			add("var %s %s", name, str(o.Type()))
		case *types.TypeName:
			u := o.Type().Underlying()
			switch u := u.(type) {
			case *types.Struct:
				add("type %s struct", name)
				for i := 0; i < u.NumFields(); i++ {
					if f := u.Field(i); f.Exported() {
						add("field %s.%s %s", name, f.Name(), str(f.Type()))
					}
				}
			default:
				add("type %s %s", name, str(u))
			}
			ms := types.NewMethodSet(types.NewPointer(o.Type()))
			for i := 0; i < ms.Len(); i++ {
				if m := ms.At(i).Obj(); m.Exported() {
					add("method %s.%s %s", name, m.Name(), str(m.Type()))
				}
			}
		}
	}
	sort.Strings(out)
	for _, l := range out {
		fmt.Println(l)
	}
	return nil
}

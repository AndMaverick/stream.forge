// Command measure counts the Go source of the module the way the technical
// dossier reports it: application source and test source separately, with
// packages, files, functions, methods, types and test functions. Lines are
// physical lines; "code" lines exclude blank lines and lines holding only a
// comment. Output is JSON on stdout.
//
//	go run ./tools/measure [-root .]
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

type Counts struct {
	Files      int `json:"files"`
	Lines      int `json:"lines"`
	CodeLines  int `json:"code_lines"`
	Funcs      int `json:"functions"`
	Methods    int `json:"methods"`
	Types      int `json:"types"`
	Tests      int `json:"test_functions,omitempty"`
	Fuzz       int `json:"fuzz_targets,omitempty"`
	Benchmarks int `json:"benchmarks,omitempty"`
}

type Report struct {
	Source   Counts            `json:"source"`
	Test     Counts            `json:"test"`
	Packages int               `json:"packages"`
	PerPkg   map[string]Counts `json:"per_package_source"`
	PerTest  map[string]Counts `json:"per_package_test"`
}

func main() {
	root := flag.String("root", ".", "module root")
	flag.Parse()
	rep := Report{PerPkg: map[string]Counts{}, PerTest: map[string]Counts{}}
	pkgs := map[string]bool{}
	fset := token.NewFileSet()
	err := filepath.Walk(*root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			n := info.Name()
			if n == ".git" || n == "vendor" || (strings.HasPrefix(n, ".") && n != ".") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") {
			return nil
		}
		isTest := strings.HasSuffix(path, "_test.go")
		f, err := parser.ParseFile(fset, path, nil, parser.ParseComments)
		if err != nil {
			return err
		}
		dir, _ := filepath.Rel(*root, filepath.Dir(path))
		pkgs[dir] = true
		c := Counts{Files: 1}
		c.Lines, c.CodeLines = lines(path)
		for _, d := range f.Decls {
			switch d := d.(type) {
			case *ast.FuncDecl:
				if d.Recv != nil {
					c.Methods++
				} else {
					c.Funcs++
				}
				if isTest && d.Recv == nil {
					switch {
					case strings.HasPrefix(d.Name.Name, "Test"):
						c.Tests++
					case strings.HasPrefix(d.Name.Name, "Fuzz"):
						c.Fuzz++
					case strings.HasPrefix(d.Name.Name, "Benchmark"):
						c.Benchmarks++
					}
				}
			case *ast.GenDecl:
				if d.Tok == token.TYPE {
					c.Types += len(d.Specs)
				}
			}
		}
		if isTest {
			add(&rep.Test, c)
			cur := rep.PerTest[dir]
			add(&cur, c)
			rep.PerTest[dir] = cur
		} else {
			add(&rep.Source, c)
			cur := rep.PerPkg[dir]
			add(&cur, c)
			rep.PerPkg[dir] = cur
		}
		return nil
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	var names []string
	for p := range pkgs {
		names = append(names, p)
	}
	sort.Strings(names)
	rep.Packages = len(names)
	b, _ := json.MarshalIndent(rep, "", "  ")
	fmt.Println(string(b))
}

func add(a *Counts, b Counts) {
	a.Files += b.Files
	a.Lines += b.Lines
	a.CodeLines += b.CodeLines
	a.Funcs += b.Funcs
	a.Methods += b.Methods
	a.Types += b.Types
	a.Tests += b.Tests
	a.Fuzz += b.Fuzz
	a.Benchmarks += b.Benchmarks
}

func lines(path string) (total, code int) {
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	inBlock := false
	for sc.Scan() {
		total++
		t := strings.TrimSpace(sc.Text())
		switch {
		case inBlock:
			if strings.Contains(t, "*/") {
				inBlock = false
			}
		case t == "" || strings.HasPrefix(t, "//"):
		case strings.HasPrefix(t, "/*"):
			if !strings.Contains(t, "*/") {
				inBlock = true
			}
		default:
			code++
		}
	}
	return
}

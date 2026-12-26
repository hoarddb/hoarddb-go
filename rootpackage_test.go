// Copyright 2026 Boeger IT Sh.p.k
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package hoarddb_test

import (
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// modulePath is the import path of the module root. It was the client of the
// single-engine server, whose opcodes a ring node refuses.
const modulePath = "github.com/hoarddb/hoarddb-go"

// TestRootPackageDeclaresNothing fails while the module root still holds a
// client: package ring is the driver, and a second entry point at the root
// sends a developer to calls every current server refuses. The root keeps its
// package comment, which says where the driver is, and nothing else.
func TestRootPackageDeclaresNothing(t *testing.T) {
	sources, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	read := 0
	for _, source := range sources {
		if strings.HasSuffix(source, "_test.go") {
			continue
		}
		read++
		if source != "doc.go" {
			t.Errorf("%s: the module root holds only doc.go; the driver is in ./ring", source)
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), source, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		if len(file.Decls) != 0 {
			t.Errorf("doc.go declares %d thing(s); the root package is its comment and nothing else", len(file.Decls))
		}
	}
	if read == 0 {
		t.Fatal("found no doc.go at the module root; `go doc` of the module would say nothing")
	}
}

// TestNothingImportsTheRootPackage fails while any Go file of the module,
// tests included, imports the module root: there is nothing there to import.
func TestNothingImportsTheRootPackage(t *testing.T) {
	read := 0
	err := filepath.WalkDir(".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if path == ".cache" || path == ".git" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") {
			return nil
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
		if err != nil {
			return err
		}
		read++
		for _, spec := range file.Imports {
			importPath, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				return err
			}
			if importPath == modulePath {
				t.Errorf("%s imports %q; use %q", path, importPath, modulePath+"/ring")
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if read == 0 {
		t.Fatal("found no Go file; the test read nothing")
	}
}

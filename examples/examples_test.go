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

package examples_test

import (
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-go/internal/servertest"
)

// rootPackage is the client of the deleted single-engine server. A ring node
// refuses its opcodes, so no example may import it.
const rootPackage = "github.com/hoarddb/hoarddb-go"

// TestNoExampleImportsTheRootPackage fails while any program under examples
// still imports the root package: a developer who copies such an example gets
// a refusal from every current server instead of a working program.
func TestNoExampleImportsTheRootPackage(t *testing.T) {
	sources, err := filepath.Glob(filepath.Join("*", "*.go"))
	if err != nil {
		t.Fatal(err)
	}
	if len(sources) == 0 {
		t.Fatal("found no example sources; the test read nothing")
	}
	for _, source := range sources {
		file, err := parser.ParseFile(token.NewFileSet(), source, nil, parser.ImportsOnly)
		if err != nil {
			t.Errorf("%s: %v", source, err)
			continue
		}
		for _, spec := range file.Imports {
			path, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				t.Errorf("%s: the import %s: %v", source, spec.Path.Value, err)
				continue
			}
			if path == rootPackage {
				t.Errorf("%s imports %q, the client of the deleted single-engine server; port it to %q", source, path, rootPackage+"/ring")
			}
		}
	}
}

// What each example must print, in part. Every example is a main package that
// reads the HOARDDB_* variables package example describes, so the test is the
// way a reader runs it.
var expectedOutput = map[string][]string{
	"hash":      {"stored ada", "read back: Ada, 36", "deleted ada: true", "gone: not found"},
	"placement": {"events placement: spread by key over the ring"},
	"upsert":    {"insert refused: ada is taken", "ada is now: Ada Lovelace"},
	"btree":     {"smallest key: apple", "largest key: pear", "a to c: apple, banana, cherry"},
	"fifo":      {"pushed 3 orders", "shipping order 1", "shipping order 3", "queue drained"},
	"lifo":      {"pushed 3 pages", "back to page 3", "back to page 1", "stack drained"},
	"consume":   {"claimed 2 jobs", "acknowledged 2", "consumed 2 jobs"},
	"heap":      {"pushed 3 jobs", "next job: backup (priority 9)", "next job: report (priority 5)", "next job: cleanup (priority 1)", "heap drained"},
	// The ring package has no blob read or write yet: a blobStore field takes a
	// count, and the example says so rather than inventing a call.
	"blob":   {"declared a blobStore field", "blob files counted: 0", "no blob put or get yet"},
	"fields": {"ada's purchases: 1", "ada bought: tea for ada", "bob bought: tea for bob", "bob's friend: Ada"},
	"errors": {"not found:", "Run '", "duplicate id: ada is taken"},
	"trust":  {"connected: hoardDB"},
	"start":  {"shipping order-1", "ada spent 450 cents"},
	// One node has no second member to copy to, so the example prints the
	// server's refusal and the sentence that names the way to a cluster.
	"alter": {"refused:", "needs at least 3 voters"},
}

// storeTypeExamples is the six store types, each of which must have an example
// of its own.
var storeTypeExamples = []string{"hash", "btree", "fifo", "lifo", "heap", "blob"}

func TestEveryStoreTypeHasAnExample(t *testing.T) {
	for _, name := range storeTypeExamples {
		if _, err := os.Stat(filepath.Join(name, "main.go")); err != nil {
			t.Errorf("there is no example for the %s store type: %v", name, err)
		}
	}
}

const licenceHeaderLines = 13

// The build doc's size rule for an example: short enough to read at a glance.
func TestEveryExampleIsUnderSixtyLines(t *testing.T) {
	for name := range expectedOutput {
		source, err := os.ReadFile(filepath.Join(name, "main.go"))
		if err != nil {
			t.Errorf("example %s: %v", name, err)
			continue
		}
		// The 13-line licence header is boilerplate, not part of what a reader
		// reads. The trust example predates this rule (step 4) and is exempt.
		if lines := strings.Count(string(source), "\n") - licenceHeaderLines; name != "trust" && lines >= 60 {
			t.Errorf("example %s is %d lines after its licence header; keep it under 60", name, lines)
		}
	}
}

func TestEveryExampleRunsAgainstAServer(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	var found []string
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		if entry.Name() == "gin" {
			t.Log("skipping gin: it is a separate module with its own go.mod; CI runs 'cd examples/gin && go test ./...'")
			continue
		}
		if entry.Name() == "internal" {
			continue // the helper package every example shares, not a program
		}
		found = append(found, entry.Name())
	}
	for name := range expectedOutput {
		if _, err := os.Stat(filepath.Join(name, "main.go")); err != nil {
			t.Errorf("example %s is missing: %v", name, err)
		}
	}
	server := servertest.Start(t, servertest.Options{})
	binaries := t.TempDir()
	for _, name := range found {
		t.Run(name, func(t *testing.T) {
			wanted, listed := expectedOutput[name]
			if !listed {
				t.Fatalf("example %s has no entry in expectedOutput: say what it must print", name)
			}
			program := filepath.Join(binaries, name)
			if built, err := exec.Command("go", "build", "-o", program, "./"+name).CombinedOutput(); err != nil {
				t.Fatalf("building example %s: %v\n%s", name, err, built)
			}
			command := exec.Command(program)
			command.Env = append(os.Environ(),
				"HOARDDB_ADDR="+server.Address,
				"HOARDDB_ROOT_USER="+server.User,
				"HOARDDB_ROOT_PASSWORD="+server.Password,
				"HOARDDB_FINGERPRINT="+server.Fingerprint)
			timer := time.AfterFunc(60*time.Second, func() { _ = command.Process.Kill() })
			defer timer.Stop()
			output, err := command.CombinedOutput()
			if err != nil {
				t.Fatalf("running example %s: %v\n%s", name, err, output)
			}
			t.Logf("example %s printed:\n%s", name, output)
			for _, want := range wanted {
				if !strings.Contains(string(output), want) {
					t.Errorf("example %s should print %q; it printed:\n%s", name, want, output)
				}
			}
			// A second run must work too: an example is run twice by anyone who
			// copies it, and the first run's buckets are still there.
			again := exec.Command(program)
			again.Env = command.Env
			if output, err := again.CombinedOutput(); err != nil {
				t.Errorf("running example %s a second time: %v\n%s", name, err, output)
			}
		})
	}
}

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
	"os/exec"
	"strings"
	"testing"
)

// TestGodocOfTheModuleNamesTheDriver reads the root package's documentation
// as a developer sees it (go doc) and checks that it sends them to package
// ring: its import path, the call that connects and the command that prints
// its documentation.
func TestGodocOfTheModuleNamesTheDriver(t *testing.T) {
	if testing.Short() {
		t.Skip("shells out to go doc")
	}
	output, err := exec.Command("go", "doc", ".").CombinedOutput()
	if err != nil {
		t.Fatalf("go doc: %v\n%s", err, output)
	}
	for _, want := range []string{
		`import "github.com/hoarddb/hoarddb-go/ring"`,
		"ring.Dial(ctx, ring.Options{",
		"go doc github.com/hoarddb/hoarddb-go/ring",
	} {
		if !strings.Contains(string(output), want) {
			t.Errorf("the root package's documentation should contain %q; it reads:\n%s", want, output)
		}
	}
}

// TestGodocOfTheDriverNamesEveryStoreFieldType reads package ring's
// documentation and checks that it names each of the six store field types a
// bucket can declare.
func TestGodocOfTheDriverNamesEveryStoreFieldType(t *testing.T) {
	if testing.Short() {
		t.Skip("shells out to go doc")
	}
	output, err := exec.Command("go", "doc", "-all", "./ring").CombinedOutput()
	if err != nil {
		t.Fatalf("go doc: %v\n%s", err, output)
	}
	for _, storeType := range []string{"fifoStore", "lifoStore", "hashStore", "btreeStore", "heapStore", "blobStore"} {
		if !strings.Contains(string(output), storeType) {
			t.Errorf("package ring's documentation never names the %s field type", storeType)
		}
	}
}

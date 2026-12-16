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
	"testing"

	hoarddb "github.com/hoarddb/hoarddb-go"
)

func stringField(t *testing.T, doc hoarddb.Document, path ...string) string {
	t.Helper()
	value, found := doc.Lookup(path...)
	if !found {
		t.Fatalf("document %s has no field %v", doc, path)
	}
	text, isString := value.AsString()
	if !isString {
		t.Fatalf("field %v of %s is not a string", path, doc)
	}
	return text
}

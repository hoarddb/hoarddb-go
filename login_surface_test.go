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
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// retiredLoginSymbols are the names of the token and plaintext login that
// the challenge-response login deleted from the driver, with no alias left.
var retiredLoginSymbols = regexp.MustCompile(`\b(WithToken|AuthToken|CapabilityAuthToken|AuthReasonToken\w*|AuthFailToken\w*|` +
	`TokenExpiresAt|TokenDeadline|NeedsRefresh|Reauthenticate|ErrLoginSpent|NewSession|plaintextLoginForTests|WithExchangeLogin|exchangeLoginForTests)\b`)

// TestNoTokenSymbolsRemain fails while any Go file of the module names a
// symbol of the token or plaintext login.
func TestNoTokenSymbolsRemain(t *testing.T) {
	var found []string
	err := filepath.WalkDir(".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() && (entry.Name() == "testdata" || strings.HasPrefix(entry.Name(), ".")) && path != "." {
			return filepath.SkipDir
		}
		if entry.IsDir() || !strings.HasSuffix(path, ".go") || path == "login_surface_test.go" {
			return nil
		}
		source, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for number, line := range strings.Split(string(source), "\n") {
			if match := retiredLoginSymbols.FindString(line); match != "" {
				found = append(found, path+":"+strconv.Itoa(number+1)+": "+match)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(found) > 0 {
		t.Fatalf("%d lines still name the token or plaintext login:\n%s", len(found), strings.Join(found, "\n"))
	}
}

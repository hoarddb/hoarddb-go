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
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/internal/codec"
	"github.com/hoarddb/hoarddb-go/internal/fakelogin"
)

// TestNoLoginFrameCarriesAPasswordOrToken records every login frame a client
// sends over several connections and checks that each one is the exchange's:
// an opening AUTH with the mechanism and a client-first, then a client-final.
// No frame carries a password, a token or a user name member (spec section 4.1).
func TestNoLoginFrameCarriesAPasswordOrToken(t *testing.T) {
	account := fakelogin.For("admin", "fake-password")
	var (
		mu      sync.Mutex
		members [][]string
	)
	recordMembers := func(frame hoarddbwire.Frame) {
		var document map[string]any
		if err := codec.Unmarshal(frame.Payload, &document); err != nil {
			t.Errorf("a %s payload does not decode: %v", frame.Op, err)
			return
		}
		names := make([]string, 0, len(document))
		for name := range document {
			names = append(names, name)
		}
		slices.Sort(names)
		mu.Lock()
		members = append(members, append([]string{frame.Op.String()}, names...))
		mu.Unlock()
	}
	server := startFake(t, func(c *fakeConn) {
		login, err := account.Serve(c.Conn)
		if err != nil {
			t.Errorf("connection %d did not run the login exchange: %v", c.index, err)
			return
		}
		recordMembers(login.Opening)
		recordMembers(login.Proof)
		c.send(login.Proof, hoarddbwire.OpAuthOK, login.Response())
		for {
			frame, err := c.read()
			if err != nil {
				return
			}
			c.send(frame, hoarddbwire.OpPong, nil)
		}
	})
	client := mustConnect(t, server.uri())
	ctx := testContext(t)
	var pings sync.WaitGroup
	for range 4 {
		pings.Add(1)
		go func() {
			defer pings.Done()
			if err := client.Ping(ctx); err != nil {
				t.Error(err)
			}
		}()
	}
	pings.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(members) < 2 {
		t.Fatalf("recorded %d login frames, want at least one exchange", len(members))
	}
	for _, frame := range members {
		switch frame[0] {
		case "AUTH":
			if want := []string{"AUTH", "capabilities", "client", "mechanism", "message", "protocol_version"}; !slices.Equal(frame, want) {
				t.Errorf("an opening AUTH carries %v, want exactly %v", frame[1:], want[1:])
			}
		case "AUTH_PROOF":
			if !slices.Equal(frame, []string{"AUTH_PROOF", "message"}) {
				t.Errorf("a client-final carries %v, want only message", frame[1:])
			}
		default:
			t.Errorf("unexpected login frame %v", frame)
		}
	}
}

// retiredLoginSymbols are the names of the token and plaintext login that
// GAP-50 deletes from the driver (spec section 6.1), with no alias left.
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

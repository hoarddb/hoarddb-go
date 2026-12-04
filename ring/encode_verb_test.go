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

package ring

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// TestAnEncodingRefusalNamesTheCommandOnce: the codec names the command in its own refusal, so a
// refused CreateBucket reads "create_bucket: field 0 has a name of 256 bytes ..." once. Before,
// the driver's wrap named it again, and a developer reading "ring: encoding create_bucket:
// create_bucket: ..." could not tell which layer spoke.
func TestAnEncodingRefusalNamesTheCommandOnce(t *testing.T) {
	server := startFakeServer(t, func(_ *fakeConn, frame hoarddbwire.Frame) {
		// A request that cannot be encoded must never reach the wire.
		t.Errorf("the client sent %s for a request it should have refused to encode", frame.Op)
	})
	client := dialFake(t, server)

	_, err := client.CreateBucket(testContext(t), "app", "User", []FieldDecl{{Name: strings.Repeat("a", 256), Type: "string"}})
	if err == nil {
		t.Fatal("CreateBucket accepted a field name of 256 bytes")
	}
	if got := strings.Count(err.Error(), "create_bucket"); got != 1 {
		t.Fatalf("the refusal names the command %d times, want once: %v", got, err)
	}
	for _, want := range []string{"256 bytes", "Send a name in that range"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("the refusal does not explain the fix with %q: %v", want, err)
		}
	}
}

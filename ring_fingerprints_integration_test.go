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
	"errors"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-go/hoarddbwire/trust"
	"github.com/hoarddb/hoarddb-go/internal/servertest"
	"github.com/hoarddb/hoarddb-go/ring"
)

// TestRingFingerprintsAgainstAServer: a real server mints its own self-signed certificate. A ring client that
// pins it as the second of Options.Fingerprints dials and reads the node; one whose pins match none is refused
// by name with the fingerprint the server presented and every pin, and the password is not tried. Needs
// HOARDDB_SERVER_BIN (scripts/fetch-server.sh).
func TestRingFingerprintsAgainstAServer(t *testing.T) {
	server := servertest.Start(t, servertest.Options{})
	ctx := testContext(t)
	_, wrongA := otherKey(t)
	wrongB := "SHA256:" + strings.Repeat("0f", 32)

	client, err := ring.Dial(ctx, ring.Options{Addr: server.Address, User: server.User, Password: server.Password,
		Fingerprints: []string{wrongA, server.Fingerprint}})
	if err != nil {
		t.Fatalf("Dial with the server's fingerprint second of Fingerprints: %v", err)
	}
	node, err := client.DescribeNode(ctx)
	if err != nil || node.NodeID == "" {
		t.Fatalf("DescribeNode through a client dialled with a pin list: %+v, %v", node, err)
	}
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}

	refused, err := ring.Dial(ctx, ring.Options{Addr: server.Address, User: server.User, Password: server.Password,
		Fingerprints: []string{wrongA, wrongB}})
	if err == nil {
		_ = refused.Close()
		t.Fatal("Dial accepted a server that matches no pin")
	}
	var mismatch *trust.MismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("Dial returned %v, want the pin-mismatch refusal", err)
	}
	for _, want := range []string{server.Fingerprint, wrongA, wrongB, "Options.Fingerprints"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal does not contain %q: %v", want, err)
		}
	}
}

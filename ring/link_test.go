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

import "testing"

// TestAClientKeepsItsConnectionInALink: the one connection a Client holds lives in the link,
// knows the address it dialled, and is up until the server ends it.
func TestAClientKeepsItsConnectionInALink(t *testing.T) {
	server := pingServer(t)
	client := dialFake(t, server)
	if client.home.links[0].addr != server.addr() {
		t.Fatalf("the link dialled %q, want the address the client was dialled at, %q", client.home.links[0].addr, server.addr())
	}
	if _, err := ping(t, client, "first"); err != nil {
		t.Fatalf("the first ping failed: %v", err)
	}
	if !client.home.links[0].up() {
		t.Fatal("the link reports no connection although the ping was answered on it")
	}
	if _, err := ping(t, client, "die"); err == nil {
		t.Fatal("the ping whose connection the server closed reported success")
	}
	if client.home.links[0].up() {
		t.Fatal("the link reports a live connection after the server ended it")
	}
}

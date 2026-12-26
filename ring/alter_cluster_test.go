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
	"bytes"
	"fmt"
	"reflect"
	"testing"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// alterClusterVia calls Client.AlterCluster by name with stale_reads set to on, so this test
// compiles, and fails at its assertion, on a driver that has no such method.
func alterClusterVia(t *testing.T, client *Client, on bool) reflect.Value {
	t.Helper()
	method := reflect.ValueOf(client).MethodByName("AlterCluster")
	if !method.IsValid() {
		t.Fatal("ring.Client has no AlterCluster: a caller cannot turn stale_reads on or off")
	}
	change := reflect.New(method.Type().In(1)).Elem()
	change.FieldByName("StaleReads").Set(reflect.ValueOf(&on))
	out := method.Call([]reflect.Value{reflect.ValueOf(testContext(t)), change})
	if err, _ := out[1].Interface().(error); err != nil {
		t.Fatalf("AlterCluster(stale_reads %t): %v", on, err)
	}
	return out[0]
}

// TestAlterClusterSendsTheVectorBytesAndReadsTheRow: AlterCluster sends the request bytes of the
// vector rows and returns the row the server answered, the value after the commit, what it was and
// its default.
func TestAlterClusterSendsTheVectorBytesAndReadsTheRow(t *testing.T) {
	for _, c := range []struct {
		vector string
		on     bool
		want   string
	}{
		{"ring admin: turn stale_reads on", true, "node-a 41 stale_reads true was false default false set"},
		{"ring admin: turn stale_reads off", false, "node-a 42 stale_reads false was true default false default"},
	} {
		wantRequest, response := membershipVector(t, c.vector)
		sent := make(chan []byte, 4)
		server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
			sent <- frame.Payload
			conn.reply(frame, response)
		})
		client, err := Dial(testContext(t), server.options())
		if err != nil {
			t.Fatal(err)
		}
		got := alterClusterVia(t, client, c.on)
		_ = client.Close()
		if request := <-sent; !bytes.Equal(request, wantRequest) {
			t.Errorf("%s: the driver sent %x, want the vector's %x", c.vector, request, wantRequest)
		}
		row := got.FieldByName("Settings").Index(0)
		text := fmt.Sprintf("%s %d %s %t was %t default %t %s", got.FieldByName("Node").String(), got.FieldByName("StateSeq").Int(),
			row.FieldByName("Key").String(), row.FieldByName("Value").Interface().(bool), row.FieldByName("Was").Interface().(bool),
			row.FieldByName("Default").Interface().(bool), row.FieldByName("Source").String())
		if text != c.want {
			t.Errorf("%s: AlterCluster returned %q, want %q", c.vector, text, c.want)
		}
	}
}

// TestDescribeNodeCarriesStaleReads: describe_node of a member while stale_reads is on reaches the
// caller as NodeDescription.StaleReads true.
func TestDescribeNodeCarriesStaleReads(t *testing.T) {
	_, response := membershipVector(t, "ring admin: describe a member while stale_reads is on")
	got := describeNodeAnswering(t, response)
	if stale := reflect.ValueOf(got).FieldByName("StaleReads"); !stale.IsValid() || !stale.Bool() {
		t.Fatalf("DescribeNode of a member with stale_reads on gave %+v, want StaleReads true", got)
	}
}

// TestDescribeNodeCarriesTheWaitForADownMember: describe_node of a member whose pairs wait for down
// members reaches the caller with how many wait, for whom and for how long.
func TestDescribeNodeCarriesTheWaitForADownMember(t *testing.T) {
	_, response := membershipVector(t, "ring admin: describe a member that waits for two down members")
	got := reflect.ValueOf(describeNodeAnswering(t, response))
	waiting, member, left, members := got.FieldByName("Waiting"), got.FieldByName("WaitingFor"), got.FieldByName("WaitingLeftMS"), got.FieldByName("WaitingMembers")
	if !waiting.IsValid() || !member.IsValid() || !left.IsValid() || !members.IsValid() {
		t.Fatalf("NodeDescription has no Waiting, WaitingFor, WaitingLeftMS or WaitingMembers: %+v", got.Interface())
	}
	if waiting.Int() != 2 || member.String() != "n2" || left.Int() != 300000 || members.Len() != 2 {
		t.Fatalf("DescribeNode gave waiting %d for %q with %d ms left and %d members, want 2, n2, 300000 and 2",
			waiting.Int(), member.String(), left.Int(), members.Len())
	}
	if first := members.Index(0); first.FieldByName("Member").String() != "n2" || first.FieldByName("Pairs").Int() != 1 || first.FieldByName("LeftMS").Int() != 300000 {
		t.Fatalf("the first waited member is %+v, want n2 with 1 pair and 300000 ms left", first.Interface())
	}
}

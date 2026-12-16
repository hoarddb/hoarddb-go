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
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// describeNodeAnswering dials a server that answers every describe_node with payload and returns
// what DescribeNode made of it.
func describeNodeAnswering(t *testing.T, payload []byte) NodeDescription {
	t.Helper()
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		request, err := ringwire.DecodeRingAdmin(frame.Payload)
		if err != nil || request.Cmd != ringwire.AdminDescribeNode {
			t.Errorf("the request was %+v, %v", request, err)
			return
		}
		conn.reply(frame, payload)
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	got, err := client.DescribeNode(testContext(t))
	if err != nil {
		t.Fatalf("DescribeNode: %v", err)
	}
	return got
}

// TestDescribeNodeOfAMemberThatIsCatchingUp: a restarted member that serves while 5,383 of its pairs
// are behind. DescribeNode dropped catch_up, so a caller saw Serving "ok" and nothing that says
// stopping another node is not safe yet. The reply is built here: the shared corpus once held it
// as a hand-added row, which the server's generator never wrote and its first run dropped.
func TestDescribeNodeOfAMemberThatIsCatchingUp(t *testing.T) {
	response, err := bson.Marshal(bson.D{
		{Key: "cmd", Value: "describe_node"}, {Key: "node_id", Value: "node-b"}, {Key: "version", Value: "devel"},
		{Key: "uptime_ms", Value: int64(900)}, {Key: "member_state", Value: "active"}, {Key: "members", Value: int32(3)},
		{Key: "voters", Value: int32(3)}, {Key: "epoch", Value: int64(2)}, {Key: "leader", Value: "node-a"},
		{Key: "default_rf", Value: int32(2)}, {Key: "serving", Value: "ok"}, {Key: "state_range", Value: "1-4"},
		{Key: "catch_up", Value: bson.D{{Key: "pairs_behind", Value: int64(5383)}, {Key: "held", Value: int64(2)},
			{Key: "seeding", Value: int64(1)}, {Key: "checked", Value: true}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	got := describeNodeAnswering(t, response)
	if got.Serving != "ok" || got.NodeID != "node-b" {
		t.Fatalf("DescribeNode gave %+v", got)
	}
	if got.CatchUp == nil {
		t.Fatal("DescribeNode dropped catch_up: CatchUp is nil for a member that is catching up")
	}
	if want := (CatchUp{PairsBehind: 5383, Held: 2, Seeding: 1, Checked: true}); *got.CatchUp != want {
		t.Fatalf("CatchUp is %+v, want %+v", *got.CatchUp, want)
	}
	if got.CatchUp.CaughtUp() {
		t.Fatal("a member with pairs behind reads as caught up")
	}
}

// TestDescribeNodeCaughtUpNeedsACheckedPass: three zeros say nothing until the node has looked at its
// copies, so only checked with three zeros is caught up.
func TestDescribeNodeCaughtUpNeedsACheckedPass(t *testing.T) {
	cases := []struct {
		state CatchUp
		want  bool
	}{
		{CatchUp{Checked: true}, true},
		{CatchUp{}, false},
		{CatchUp{PairsBehind: 1, Checked: true}, false},
		{CatchUp{Held: 1, Checked: true}, false},
		{CatchUp{Seeding: 1, Checked: true}, false},
	}
	for _, c := range cases {
		if got := c.state.CaughtUp(); got != c.want {
			t.Errorf("%+v: CaughtUp is %v, want %v", c.state, got, c.want)
		}
	}
}

// TestDescribeNodeWithoutCatchUp: a server that sends no catch_up (every server before the member
// existed) leaves CatchUp nil, which is "the server did not say" and never "caught up".
func TestDescribeNodeWithoutCatchUp(t *testing.T) {
	if got := describeNodeAnswering(t, v111NodeReply(t, "held")); got.CatchUp != nil {
		t.Fatalf("an absent catch_up reached the caller as %+v", got.CatchUp)
	}
}

// TestDescribeNodeCatchUpOfZerosIsAnAnswer: a node that has not looked at its copies yet answers
// three zeros and checked false; the caller gets that, not nil.
func TestDescribeNodeCatchUpOfZerosIsAnAnswer(t *testing.T) {
	raw, err := bson.Marshal(bson.D{
		{Key: "cmd", Value: "describe_node"}, {Key: "node_id", Value: "node-a"}, {Key: "version", Value: "devel"},
		{Key: "uptime_ms", Value: int64(900)}, {Key: "member_state", Value: "active"}, {Key: "members", Value: int32(3)},
		{Key: "voters", Value: int32(3)}, {Key: "epoch", Value: int64(2)}, {Key: "leader", Value: "node-b"},
		{Key: "default_rf", Value: int32(2)}, {Key: "serving", Value: "ok"}, {Key: "state_range", Value: "1-4"},
		{Key: "catch_up", Value: bson.D{{Key: "pairs_behind", Value: int64(0)}, {Key: "held", Value: int64(0)},
			{Key: "seeding", Value: int64(0)}, {Key: "checked", Value: false}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	got := describeNodeAnswering(t, raw)
	if got.CatchUp == nil || *got.CatchUp != (CatchUp{}) || got.CatchUp.CaughtUp() {
		t.Fatalf("a catch_up of zeros reached the caller as %+v", got.CatchUp)
	}
}

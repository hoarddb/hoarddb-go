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

// v111NodeReply is a describe_node reply as the released server v1.1.1 writes it on a cluster member:
// password_key after cluster_version. Written with bson directly, not with this module's encoder.
func v111NodeReply(t *testing.T, passwordKey string) []byte {
	t.Helper()
	raw, err := bson.Marshal(bson.D{
		{Key: "cmd", Value: "describe_node"}, {Key: "node_id", Value: "node-a"}, {Key: "version", Value: "1.1.1"},
		{Key: "uptime_ms", Value: int64(61000)}, {Key: "member_state", Value: "active"}, {Key: "members", Value: int32(3)},
		{Key: "voters", Value: int32(3)}, {Key: "epoch", Value: int64(2)}, {Key: "leader", Value: "node-b"},
		{Key: "default_rf", Value: int32(2)}, {Key: "serving", Value: "ok"}, {Key: "state_range", Value: "1-3"},
		{Key: "cluster_version", Value: int32(3)}, {Key: "password_key", Value: passwordKey},
	})
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// TestDescribeNodeOfAV111ClusterMember: BUG-0952. DescribeNode against the released v1.1.1 server failed
// because its reply carries password_key.
func TestDescribeNodeOfAV111ClusterMember(t *testing.T) {
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		request, err := ringwire.DecodeRingAdmin(frame.Payload)
		if err != nil || request.Cmd != ringwire.AdminDescribeNode {
			t.Errorf("the request was %+v, %v", request, err)
			return
		}
		conn.reply(frame, v111NodeReply(t, "held"))
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	got, err := client.DescribeNode(testContext(t))
	if err != nil {
		t.Fatalf("DescribeNode against a v1.1.1 cluster member: %v", err)
	}
	if got.NodeID != "node-a" || got.ClusterVersion != 3 || got.PasswordKey != "held" || got.KeyID != "" || got.ClusterIdentity != "" {
		t.Fatalf("DescribeNode gave %+v", got)
	}
}

// TestDescribeNodeReturnsTheKeysTheServerSends: key_id, cluster_identity and password_key come back as the
// server's words.
func TestDescribeNodeReturnsTheKeysTheServerSends(t *testing.T) {
	node := ringwire.RingAdminNode{NodeID: "node-a", Version: "1.1.2", UptimeMS: 1, MemberState: "active", Members: 3, Voters: 3, Epoch: 2,
		Leader: "node-b", DefaultRF: 2, Serving: ringwire.ServingOK, ClusterVersion: 4, KeyID: "SHA256:own", ClusterIdentity: "SHA256:cluster",
		PasswordKey: ringwire.PasswordKeyFetching, Host: &ringwire.RingAdminHost{CPUs: 2}}
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		adminReplyFrame(t, conn, frame, ringwire.RingAdminReply{Cmd: ringwire.AdminDescribeNode, Node: &node})
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	got, err := client.DescribeNode(testContext(t))
	if err != nil {
		t.Fatal(err)
	}
	if got.KeyID != "SHA256:own" || got.ClusterIdentity != "SHA256:cluster" || got.PasswordKey != "fetching" {
		t.Fatalf("DescribeNode gave %+v", got)
	}
}

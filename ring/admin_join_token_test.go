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
	"context"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

const (
	tokenID    = "3b1f0c9e2d7a6b5c"
	tokenUntil = "2027-01-15 09:00:00 UTC"
	startLine  = "\nhoarddb-server --join hdb1-ATsfDJ4temtcAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAa0ngEAETbm9kZS1hLmV4YW1wbGU6NDQzM33iyoY"
)

// TestJoinTokenSendsTheVectorBytes: each form of JoinToken, and ReplaceNode, sends byte for byte the
// vector's request and returns every line of the answer.
func TestJoinTokenSendsTheVectorBytes(t *testing.T) {
	cases := []struct {
		vector, result string
		call           func(ctx context.Context, client *Client) (MembershipResult, error)
	}{
		{"ring admin: join_token", "Join token " + tokenID + " admits a data node once, until " + tokenUntil + ". Start the new node with this line:" + startLine,
			func(ctx context.Context, client *Client) (MembershipResult, error) {
				return client.JoinToken(ctx, JoinTokenStatement{})
			}},
		{"ring admin: join_token for a witness", "Join token " + tokenID + " admits a witness once, until " + tokenUntil + ". Start the new node with this line:" + startLine,
			func(ctx context.Context, client *Client) (MembershipResult, error) {
				return client.JoinToken(ctx, JoinTokenStatement{Witness: true, TTL: 30 * time.Minute})
			}},
		{"ring admin: list the join tokens", "ID                ROLE     REPLACES      EXPIRES                  STATE\n" + tokenID + "  data     -             " + tokenUntil + "  unused",
			func(ctx context.Context, client *Client) (MembershipResult, error) {
				return client.JoinToken(ctx, JoinTokenStatement{List: true})
			}},
		{"ring admin: revoke a join token", "Cancelled join token " + tokenID + ": no node can join with it. Run 'join-token' for a new one.",
			func(ctx context.Context, client *Client) (MembershipResult, error) {
				return client.JoinToken(ctx, JoinTokenStatement{Revoke: tokenID})
			}},
		{"ring admin: replace_node for a join token", "Join token " + tokenID + " replaces node-b once, until " + tokenUntil + ". Start node-b again with its node id and an empty ring directory, with this line:" + startLine,
			func(ctx context.Context, client *Client) (MembershipResult, error) {
				return client.ReplaceNode(ctx, "node-b", false)
			}},
	}
	for _, c := range cases {
		t.Run(c.vector, func(t *testing.T) {
			checkMembershipCall(t, c.vector, MembershipResult{Epoch: 2, StateSeq: 9, Result: c.result}, c.call)
		})
	}
}

// TestReplaceNodeAcceptingLossSendsTheMember: no vector row holds accept_loss without an address, so the
// members of the request are read back.
func TestReplaceNodeAcceptingLossSendsTheMember(t *testing.T) {
	_, answer := membershipVector(t, "ring admin: replace_node for a join token")
	sent := make(chan []byte, 1)
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		sent <- frame.Payload
		conn.reply(frame, answer)
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	if _, err := client.ReplaceNode(testContext(t), "node-b", true); err != nil {
		t.Fatal(err)
	}
	want, err := bson.Marshal(bson.D{{Key: "cmd", Value: "replace_node"}, {Key: "node_id", Value: "node-b"}, {Key: "accept_loss", Value: true}})
	if err != nil {
		t.Fatal(err)
	}
	if got := <-sent; string(got) != string(want) {
		t.Errorf("ReplaceNode accepting the loss sent\n  %x\nwant\n  %x", got, want)
	}
}

// TestJoinTokenRefusesWhatNoServerTakes: a lifetime that is not whole seconds would be cut to another one (half a
// second to the default hour), and two forms at once have no meaning. Neither sends a frame.
func TestJoinTokenRefusesWhatNoServerTakes(t *testing.T) {
	server := startFakeServer(t, func(_ *fakeConn, frame hoarddbwire.Frame) {
		t.Errorf("a refused JoinToken sent %x", frame.Payload)
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	for want, statement := range map[string]JoinTokenStatement{
		"whole seconds":        {TTL: 500 * time.Millisecond},
		"1 minute to 24 hours": {TTL: 48 * time.Hour},
		"one thing at a time":  {List: true, Revoke: tokenID},
	} {
		_, err := client.JoinToken(testContext(t), statement)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("JoinToken(%+v): %v, want a refusal that says %q", statement, err, want)
		}
	}
}

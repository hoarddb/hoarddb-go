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
	"testing"
)

const joinedResult = "Added node-b as a member: joining, then active when it holds the slots it will own (epoch 2)"

// TestJoinKeepsItsPublishedBytes: [GUARD Join sends exactly the frames v0.1.1 sent for the same
// arguments, the vectors' join and witness-join rows, and JoinWithKey with an empty key id sends
// the same bytes again].
func TestJoinKeepsItsPublishedBytes(t *testing.T) {
	plain := MembershipResult{Epoch: 2, StateSeq: 9, Result: joinedResult}
	checkMembershipCall(t, "ring admin: join", plain, func(ctx context.Context, client *Client) (MembershipResult, error) {
		return client.Join(ctx, "node-b", "node-b.example:4433", false)
	})
	checkMembershipCall(t, "ring admin: join", plain, func(ctx context.Context, client *Client) (MembershipResult, error) {
		return client.JoinWithKey(ctx, "node-b", "node-b.example:4433", "", false)
	})
	witness := MembershipResult{Epoch: 2, StateSeq: 9, Result: "Added node-w as a witness (epoch 2)"}
	checkMembershipCall(t, "ring admin: join as a witness", witness, func(ctx context.Context, client *Client) (MembershipResult, error) {
		return client.Join(ctx, "node-w", "node-w.example:4433", true)
	})
	checkMembershipCall(t, "ring admin: join as a witness", witness, func(ctx context.Context, client *Client) (MembershipResult, error) {
		return client.JoinWithKey(ctx, "node-w", "node-w.example:4433", "", true)
	})
}

// TestJoinWithKeySendsTheKeyID: [GUARD JoinWithKey writes key_id after data_addr, byte for byte the
// vector's request].
func TestJoinWithKeySendsTheKeyID(t *testing.T) {
	checkMembershipCall(t, "ring admin: join with a key id", MembershipResult{Epoch: 2, StateSeq: 9, Result: joinedResult},
		func(ctx context.Context, client *Client) (MembershipResult, error) {
			return client.JoinWithKey(ctx, "node-b", "node-b.example:4433", "SHA256:5e318f8cf9cbe249a30812b8ca132d691ded7a91991413558db5758575f5e01f", false)
		})
}

// TestReplaceNodeWithKeyMatchesTheVectors: [GUARD ReplaceNodeWithKey with an empty key id and no
// acceptLoss sends the published ReplaceNode bytes; acceptLoss alone sends the accept_loss row; both
// send the accept_loss and key_id row].
func TestReplaceNodeWithKeyMatchesTheVectors(t *testing.T) {
	replaced := "Replacing node-b@node-b.example:4433: joining, then active when it holds the 5461 pairs it owns (epoch 2). Run 'status seeding' on node-b to follow it"
	checkMembershipCall(t, "ring admin: replace_node", MembershipResult{Epoch: 2, StateSeq: 9, Result: replaced},
		func(ctx context.Context, client *Client) (MembershipResult, error) {
			return client.ReplaceNodeWithKey(ctx, "node-b", "node-b.example:4433", "", false)
		})
	lost := "Replacing node-b@node-b.example:4433: joining, then active when it holds the 2731 pairs it owns (epoch 2). Run 'status seeding' on node-b to follow it"
	checkMembershipCall(t, "ring admin: replace_node accepting the loss", MembershipResult{Epoch: 2, StateSeq: 9, Result: lost},
		func(ctx context.Context, client *Client) (MembershipResult, error) {
			return client.ReplaceNodeWithKey(ctx, "node-b", "node-b.example:4433", "", true)
		})
	checkMembershipCall(t, "ring admin: replace_node with a key id and accepting the loss", MembershipResult{Epoch: 2, StateSeq: 9, Result: lost},
		func(ctx context.Context, client *Client) (MembershipResult, error) {
			return client.ReplaceNodeWithKey(ctx, "node-b", "node-b.example:4433", "SHA256:5e318f8cf9cbe249a30812b8ca132d691ded7a91991413558db5758575f5e01f", true)
		})
}

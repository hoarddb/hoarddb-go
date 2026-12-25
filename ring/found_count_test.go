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
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// foundWithClient dials a fake server for the bucket of entityClient that answers every keyed
// request "found" with count elements, which no hoarddb server does for a read of one thing.
func foundWithClient(t *testing.T, count int) *Client {
	t.Helper()
	element := mustMarshal(t, bson.D{{Key: "sku", Value: "book"}})
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		if frame.Op == hoarddbwire.OpRingAdmin {
			request, err := ringwire.DecodeRingAdmin(frame.Payload)
			if err != nil {
				t.Error(err)
				return
			}
			adminReplyFrame(t, conn, frame, ringwire.RingAdminReply{Cmd: request.Cmd, BucketID: 41, State: "active", DeclVersion: 2, SchemaVersionSeen: 2,
				Fields: []ringwire.RingAdminReplyField{{ID: 1, Name: "_id_", Type: "string"}, {ID: 2, Name: "Name", Type: "string"},
					{ID: 5, Name: "Purchases", Type: "fifoStore"}, {ID: 6, Name: "Friends", Type: "hashStore"}}})
			return
		}
		found := true
		reply := ringwire.RingReply{WriteOutcome: ringwire.OutcomeApplied, Found: &found}
		for range count {
			reply.Elements = append(reply.Elements, element)
		}
		payload, err := ringwire.EncodeRingReply(reply)
		if err != nil {
			conn.refuse(frame, ringwire.CodeInvalidArgument, err.Error())
			return
		}
		conn.reply(frame, payload)
	})
	return dialFake(t, server)
}

// TestAFoundReplyWithoutExactlyOneElementIsNotNotFound: a reply that says found and carries no
// element, or two, is a reply this client cannot read. Reporting it as "not found" would tell a
// program that a document does not exist, or that a pop removed nothing, when the server said
// the opposite.
func TestAFoundReplyWithoutExactlyOneElementIsNotNotFound(t *testing.T) {
	for _, count := range []int{0, 2} {
		t.Run(fmt.Sprintf("%d elements", count), func(t *testing.T) {
			users := foundWithClient(t, count).Bucket("app", "User")
			ctx := testContext(t)
			reads := map[string]func(context.Context) error{
				"Get":      func(ctx context.Context) error { _, err := users.Get(ctx, "ada"); return err },
				"StoreGet": func(ctx context.Context) error { _, err := users.StoreGet(ctx, "ada", "Friends", "grace"); return err },
				"Pop":      func(ctx context.Context) error { _, err := users.Pop(ctx, "ada", "Purchases"); return err },
				"Take":     func(ctx context.Context) error { _, err := users.Take(ctx, "ada", "Friends", "grace"); return err },
			}
			for name, read := range reads {
				err := read(ctx)
				if err == nil {
					t.Errorf("%s answered without an error for a found reply of %d elements", name, count)
					continue
				}
				if errors.Is(err, ErrNotFound) {
					t.Errorf("%s reported ErrNotFound for a reply that says found: %v", name, err)
				}
				if !strings.Contains(err.Error(), fmt.Sprintf("%d elements", count)) {
					t.Errorf("%s: the error does not say what the server sent: %v", name, err)
				}
			}
		})
	}
}

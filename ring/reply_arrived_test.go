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
	"errors"
	"fmt"
	"strings"
	"testing"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// A frame that arrived is an answer, even when this client cannot use it: the request may have
// been applied, and a plain resend could apply it a second time. These tests pin the six paths
// that return an error after a reply frame arrived, so IsUnknownOutcome answers true for them,
// and pin that their message text did not move. The sixth is an answer the server did send, but
// not a usable one: a batch reply that names another number of answers than the frame carried.
// An answered UNAVAILABLE is the seventh: the server answered, but on the ring that answer does
// not say the write was not applied, so a write that ends on it is unknown too.

// TestIsUnknownOutcomeForAReplyThatArrivedButCouldNotBeUsed: a decode error of a reply that
// arrived, a reply that names another command, and a frame that is not a reply are all a sent
// request whose outcome this client cannot know.
func TestIsUnknownOutcomeForAReplyThatArrivedButCouldNotBeUsed(t *testing.T) {
	t.Run("a keyed write whose reply does not decode is unknown", func(t *testing.T) {
		scene := newRouteScene(t)
		scene.members["node-c"].setOnKeyed(func(conn *fakeConn, frame hoarddbwire.Frame) bool {
			conn.reply(frame, []byte("this is not a ring reply"))
			return true
		})
		id := scene.keysOwnedBy("app", "node-c", 1)[0]
		_, err := scene.bucket("app").Insert(testContext(t), id, Doc{"Name": "Ada"})
		if err == nil || !strings.Contains(err.Error(), "decoding the reply from") {
			t.Fatalf("a keyed write whose reply did not decode failed with %v, want the decode error", err)
		}
		if !IsUnknownOutcome(fmt.Errorf("ingest: the insert of %s: %w", id, err)) {
			t.Fatalf("IsUnknownOutcome(%v) = false, want true: a reply frame arrived, so the write may have been applied", err)
		}
	})
	t.Run("a batch whose reply does not decode is unknown", func(t *testing.T) {
		scene := newRouteScene(t)
		for _, member := range scene.members {
			member.onBatch = func(conn *fakeConn, frame hoarddbwire.Frame) bool {
				conn.reply(frame, []byte("this is not a ring reply"))
				return true
			}
		}
		id := scene.keysOwnedBy("app", "node-c", 1)[0]
		batch := scene.client.NewBatch()
		if _, err := scene.bucket("app").In(batch).Insert(testContext(t), id, Doc{"Name": "Ada"}); err != nil {
			t.Fatal(err)
		}
		_, err := batch.Send(testContext(t))
		if err == nil || !strings.Contains(err.Error(), "decoding the batch reply") {
			t.Fatalf("a batch whose reply did not decode failed with %v, want the decode error", err)
		}
		if !IsUnknownOutcome(fmt.Errorf("restore: the batch of %s: %w", id, err)) {
			t.Fatalf("IsUnknownOutcome(%v) = false, want true: a reply frame arrived, so the batch may have been applied", err)
		}
	})
	t.Run("an admin write whose reply does not decode is unknown", func(t *testing.T) {
		client := dialFake(t, startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
			if frame.Op == hoarddbwire.OpRingAdmin {
				conn.reply(frame, []byte("this is not a ring admin reply"))
			}
		}))
		_, err := client.CreateBucket(testContext(t), "app", "User", []FieldDecl{{Name: "Name", Type: "string"}})
		if err == nil || !strings.Contains(err.Error(), "decoding the create_bucket reply") {
			t.Fatalf("a create_bucket whose reply did not decode failed with %v, want the decode error", err)
		}
		if !IsUnknownOutcome(fmt.Errorf("wrapped: %w", err)) {
			t.Fatalf("IsUnknownOutcome(%v) = false, want true: a reply frame arrived, so the create may have been applied", err)
		}
	})
	t.Run("an admin write answered with another command is unknown", func(t *testing.T) {
		client := dialFake(t, startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
			if frame.Op != hoarddbwire.OpRingAdmin {
				return
			}
			payload, err := ringwire.EncodeRingAdminReply(ringwire.RingAdminReply{
				Cmd: ringwire.AdminShowDatabases, Databases: []ringwire.RingAdminDatabase{},
			})
			if err != nil {
				t.Error(err)
				return
			}
			conn.reply(frame, payload)
		}))
		_, err := client.CreateBucket(testContext(t), "app", "User", []FieldDecl{{Name: "Name", Type: "string"}})
		if err == nil || !strings.Contains(err.Error(), "asked create_bucket and the server answered show_databases") {
			t.Fatalf("a create_bucket answered with show_databases failed with %v, want the mismatch error", err)
		}
		if !IsUnknownOutcome(fmt.Errorf("wrapped: %w", err)) {
			t.Fatalf("IsUnknownOutcome(%v) = false, want true: the server answered, so the create may have been applied", err)
		}
	})
	t.Run("an admin write answered with a frame that is not a reply is unknown", func(t *testing.T) {
		client := dialFake(t, startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
			if frame.Op == hoarddbwire.OpRingAdmin {
				conn.send(hoarddbwire.Frame{Op: hoarddbwire.OpGet, ID: frame.ID})
			}
		}))
		_, err := client.CreateBucket(testContext(t), "app", "User", []FieldDecl{{Name: "Name", Type: "string"}})
		if err == nil || !strings.Contains(err.Error(), "was answered with opcode GET, want RING_REPLY") {
			t.Fatalf("a create_bucket answered with GET failed with %v, want the frame error", err)
		}
		if !IsUnknownOutcome(fmt.Errorf("wrapped: %w", err)) {
			t.Fatalf("IsUnknownOutcome(%v) = false, want true: a frame arrived, so the create may have been applied", err)
		}
	})
	t.Run("a batch answered with the wrong number of answers is unknown", func(t *testing.T) {
		scene := newRouteScene(t)
		payload, err := ringwire.EncodeRingReply(ringwire.RingReply{})
		if err != nil {
			t.Fatal(err)
		}
		for _, member := range scene.members {
			member.onBatch = func(conn *fakeConn, frame hoarddbwire.Frame) bool {
				conn.reply(frame, payload)
				return true
			}
		}
		id := scene.keysOwnedBy("app", "node-c", 1)[0]
		batch := scene.client.NewBatch()
		if _, err := scene.bucket("app").In(batch).Insert(testContext(t), id, Doc{"Name": "Ada"}); err != nil {
			t.Fatal(err)
		}
		_, err = batch.Send(testContext(t))
		if err == nil || !strings.Contains(err.Error(), "with 0 answers") {
			t.Fatalf("a batch answered with another number of answers failed with %v, want the count mismatch", err)
		}
		if !IsUnknownOutcome(fmt.Errorf("restore: the batch of %s: %w", id, err)) {
			t.Fatalf("IsUnknownOutcome(%v) = false, want true: the batch reached the server and its reply arrived", err)
		}
	})
	t.Run("an answered UNAVAILABLE to a write is unknown, and still the refusal", func(t *testing.T) {
		client := dialFake(t, startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
			if frame.Op == hoarddbwire.OpRingAdmin {
				conn.refuse(frame, ringwire.CodeUnavailable, "the node is not ready")
			}
		}))
		err := client.DropBucket(testContext(t), "app", "User", "User")
		var refusal *Error
		if !errors.As(err, &refusal) || refusal.Code != ringwire.CodeUnavailable {
			t.Fatalf("the drop_bucket failed with %v, want it to wrap the server's UNAVAILABLE", err)
		}
		if !IsUnknownOutcome(fmt.Errorf("wrapped: %w", err)) {
			t.Fatalf("IsUnknownOutcome(%v) = false, want true: the drop was sent and the server's UNAVAILABLE does not say it was not applied", err)
		}
	})
}

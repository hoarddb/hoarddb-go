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
	"time"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// These tests pin the true and false set of IsUnknownOutcome, one test per path a sent and
// unanswered request fails on: a lone keyed write, a batch, a link whose deadline passed with no
// answer, and a link that ended after the request was written. Every assertion wraps the error
// once with %w, so the predicate has to match through a caller's own wrap and cannot be met by
// comparing text.

// TestIsUnknownOutcomeForALoneWrite: a keyed write that was sent and never answered is unknown,
// and a write the server refused is not.
func TestIsUnknownOutcomeForALoneWrite(t *testing.T) {
	t.Run("a write both sends of which lost their connection is unknown", func(t *testing.T) {
		scene := newRouteScene(t)
		closeOnKeyed(scene.members["node-c"])
		id := scene.keysOwnedBy("app", "node-c", 1)[0]
		_, err := scene.bucket("app").Insert(testContext(t), id, Doc{"Name": "Ada"})
		if err == nil {
			t.Fatal("a write whose two sends both lost their connection reported success")
		}
		if !strings.Contains(err.Error(), "may or may not have applied it") {
			t.Fatalf("the write failed with %q, want the driver's unknown-outcome error", err)
		}
		if !IsUnknownOutcome(fmt.Errorf("ingest: the insert of %s: %w", id, err)) {
			t.Fatalf("IsUnknownOutcome(%v) = false, want true: the write was sent and never answered", err)
		}
	})
	t.Run("a write the server refused is not unknown", func(t *testing.T) {
		scene := newRouteScene(t)
		scene.members["node-c"].setOnKeyed(func(conn *fakeConn, frame hoarddbwire.Frame) bool {
			conn.refuse(frame, ringwire.CodeNotFound, "the fake holds no such document")
			return true
		})
		id := scene.keysOwnedBy("app", "node-c", 1)[0]
		_, err := scene.bucket("app").Insert(testContext(t), id, Doc{"Name": "Ada"})
		var refusal *Error
		if !errors.As(err, &refusal) {
			t.Fatalf("the insert failed with %v, want the server's refusal", err)
		}
		if IsUnknownOutcome(fmt.Errorf("ingest: the insert of %s: %w", id, err)) {
			t.Fatalf("IsUnknownOutcome(%v) = true, want false: the server answered that nothing was written", err)
		}
	})
}

// TestIsUnknownOutcomeForABatch: a batch is never sent again, so a link that ended under its
// frame leaves the whole frame unknown; a batch frame the server refused does not.
func TestIsUnknownOutcomeForABatch(t *testing.T) {
	t.Run("a batch whose link ended is unknown", func(t *testing.T) {
		scene := newRouteScene(t)
		for _, member := range scene.members {
			member.onBatch = func(conn *fakeConn, _ hoarddbwire.Frame) bool {
				_ = conn.raw.Close()
				return true
			}
		}
		id := scene.keysOwnedBy("app", "node-c", 1)[0]
		batch := scene.client.NewBatch()
		if _, err := scene.bucket("app").In(batch).Insert(testContext(t), id, Doc{"Name": "Ada"}); err != nil {
			t.Fatal(err)
		}
		_, err := batch.Send(testContext(t))
		if err == nil {
			t.Fatal("a batch whose link ended reported success")
		}
		if !strings.Contains(err.Error(), "the connection to") {
			t.Fatalf("the batch failed with %q, want the connection-ended error", err)
		}
		if !IsUnknownOutcome(fmt.Errorf("restore: the batch of %s: %w", id, err)) {
			t.Fatalf("IsUnknownOutcome(%v) = false, want true: the frame was sent and its link ended", err)
		}
	})
	t.Run("a batch the server refused is not unknown", func(t *testing.T) {
		scene := newRouteScene(t)
		for _, member := range scene.members {
			member.onBatch = func(conn *fakeConn, frame hoarddbwire.Frame) bool {
				conn.refuse(frame, ringwire.CodeInvalidArgument, "the scene refuses every batch")
				return true
			}
		}
		id := scene.keysOwnedBy("app", "node-c", 1)[0]
		batch := scene.client.NewBatch()
		if _, err := scene.bucket("app").In(batch).Insert(testContext(t), id, Doc{"Name": "Ada"}); err != nil {
			t.Fatal(err)
		}
		_, err := batch.Send(testContext(t))
		var refusal *Error
		if !errors.As(err, &refusal) {
			t.Fatalf("the batch failed with %v, want the server's refusal", err)
		}
		if IsUnknownOutcome(fmt.Errorf("restore: the batch of %s: %w", id, err)) {
			t.Fatalf("IsUnknownOutcome(%v) = true, want false: the server answered that nothing was done", err)
		}
	})
}

// TestIsUnknownOutcomeForALinkDeadline: a request that was written and answered by nothing before
// the deadline may have been applied, so it is unknown; a context cancelled before the request
// was written could not have been applied, so it is not.
func TestIsUnknownOutcomeForALinkDeadline(t *testing.T) {
	t.Run("a request nobody answered before the deadline is unknown", func(t *testing.T) {
		client := dialFake(t, startFakeServer(t, func(*fakeConn, hoarddbwire.Frame) {}))
		client.opts.RequestTimeout = 100 * time.Millisecond
		_, err := client.DescribeBucket(context.Background(), "db", "User")
		if err == nil || !strings.Contains(err.Error(), "so the server may or may not have applied it") {
			t.Fatalf("a request nobody answered failed with %v, want the deadline's unknown-outcome text", err)
		}
		if !IsUnknownOutcome(fmt.Errorf("the dump of app: %w", err)) {
			t.Fatalf("IsUnknownOutcome(%v) = false, want true: the request was sent and never answered", err)
		}
	})
	t.Run("a context cancelled before the request was written is not unknown", func(t *testing.T) {
		client := dialFake(t, startFakeServer(t, func(*fakeConn, hoarddbwire.Frame) {}))
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err := client.DescribeBucket(ctx, "db", "User")
		if !errors.Is(err, errNotSent) {
			t.Fatalf("a call on a cancelled context failed with %v, want an error that matches errNotSent", err)
		}
		if IsUnknownOutcome(fmt.Errorf("the dump of app: %w", err)) {
			t.Fatalf("IsUnknownOutcome(%v) = true, want false: no byte of the request left this process", err)
		}
	})
}

// TestIsUnknownOutcomeForALinkThatEnded: an admin write is not a lone keyed write, so a link that
// ends under its frame is returned as the connection's error, unwrapped by any unknown-outcome
// type; it is still unknown. A refusal, and no error at all, are not.
func TestIsUnknownOutcomeForALinkThatEnded(t *testing.T) {
	t.Run("an admin write whose link ended is unknown", func(t *testing.T) {
		client := dialFake(t, startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
			if frame.Op == hoarddbwire.OpRingAdmin {
				_ = conn.raw.Close()
			}
		}))
		_, err := client.CreateBucket(testContext(t), "app", "User", []FieldDecl{{Name: "Name", Type: "string"}})
		if err == nil || !strings.Contains(err.Error(), "the connection to") {
			t.Fatalf("a create_bucket whose link ended failed with %v, want the connection-ended error", err)
		}
		if !IsUnknownOutcome(fmt.Errorf("wrapped: %w", err)) {
			t.Fatalf("IsUnknownOutcome(%v) = false, want true: the frame was written and the link ended", err)
		}
	})
	t.Run("a refusal is not unknown", func(t *testing.T) {
		client := dialFake(t, startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
			if frame.Op == hoarddbwire.OpRingAdmin {
				conn.refuse(frame, ringwire.CodePermissionDenied, "the fake grants nothing")
			}
		}))
		_, err := client.CreateBucket(testContext(t), "app", "User", []FieldDecl{{Name: "Name", Type: "string"}})
		var refusal *Error
		if !errors.As(err, &refusal) {
			t.Fatalf("the create_bucket failed with %v, want the server's refusal", err)
		}
		if IsUnknownOutcome(fmt.Errorf("wrapped: %w", err)) {
			t.Fatalf("IsUnknownOutcome(%v) = true, want false: the server refused it", err)
		}
	})
	t.Run("no error is not unknown", func(t *testing.T) {
		if IsUnknownOutcome(nil) {
			t.Fatal("IsUnknownOutcome(nil) = true, want false")
		}
	})
}

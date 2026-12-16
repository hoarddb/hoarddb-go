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

// An answered UNAVAILABLE does not promise that nothing was written: on the ring surface the
// server answers it for a write that is already applied or whose apply failed, and its own code
// says the caller cannot know which (cluster/wire/ringserve.go:ringRefusalOf,
// writepath.go:notSyncedAnswer). The ring error frame carries no outcome, so the one safe reading
// of a write's UNAVAILABLE is "unknown".
//
// The driver therefore resends it only when the owner dedupes the resend under the same request
// id: a read, and a write that repeats to the same effect (an insert, an upsert, a delete, an
// ack, a release, an extend, a store put, an update of set/unset/rename). A write that would
// apply a second time -- a push, pop, take, claim or increment -- is never resent after an
// answered UNAVAILABLE; those keep resending only on NO_QUORUM, LEASE_LAPSED and
// DECL_UNAVAILABLE, which are decided at admission. A batch is never resent at all.
//
// A write whose last send ends on an answered UNAVAILABLE -- the resends exhausted, the caller's
// deadline reached, or no resend at all because the write is not safe to repeat -- comes back
// declared unknown: IsUnknownOutcome is true and the *Error is still reachable with errors.As. A
// read that ends on it stays the node's plain refusal.

// TestAnAnsweredUnavailableIsSentAgainUnderTheSameRequestId: a lone keyed write that applies to
// the same effect is refused UNAVAILABLE once and then applied, and the driver's resend carries
// the caller's request id. A write that applies again is not resent at all, and a batch is not
// sent again: both come back unknown.
func TestAnAnsweredUnavailableIsSentAgainUnderTheSameRequestId(t *testing.T) {
	t.Run("a lone keyed write that applies to the same effect", func(t *testing.T) {
		scene := newRouteScene(t)
		scene.client.retryWait = func(int) time.Duration { return 0 }
		scene.refuseKeyed("node-c", ringwire.CodeUnavailable, 1)
		id := scene.keysOwnedBy("app", "node-c", 1)[0]
		requestID := scene.client.NextRequestID()
		if _, err := scene.bucket("app").Insert(testContext(t), id, Doc{"Name": "Ada"}, WithRequestID(requestID)); err != nil {
			t.Fatalf("refused once and then applied, the insert returned %v, want success", err)
		}
		ids := scene.keyedIDs("node-c")
		if len(ids) != 2 {
			t.Fatalf("the owner received %d keyed frames, want 2: the refusal and its one resend", len(ids))
		}
		if ids[0] != requestID || ids[1] != requestID {
			t.Fatalf("the sends carried the request ids %x, want %x twice", ids, requestID)
		}
	})
	t.Run("a write that applies again is not sent again", func(t *testing.T) {
		scene := newRouteScene(t)
		scene.client.retryWait = func(int) time.Duration { return 0 }
		scene.refuseKeyed("node-c", ringwire.CodeUnavailable, 2)
		_, err := scene.bucket("app").Push(testContext(t), scene.keysOwnedBy("app", "node-c", 1)[0], "Purchases", Doc{"title": "book"})
		if !IsUnknownOutcome(err) {
			t.Fatalf("IsUnknownOutcome(%v) = false, want true: an answered UNAVAILABLE may already have applied the push", err)
		}
		wantRefusal(t, err, ringwire.CodeUnavailable)
		if ids := scene.keyedIDs("node-c"); len(ids) != 1 {
			t.Fatalf("the owner received the push %d times, want exactly 1: it is not resent after an answered UNAVAILABLE", len(ids))
		}
	})
	t.Run("a batch is not sent again", func(t *testing.T) {
		scene := newRouteScene(t)
		for _, member := range scene.members {
			member.onBatch = func(conn *fakeConn, frame hoarddbwire.Frame) bool {
				conn.refuse(frame, ringwire.CodeUnavailable, "the scene refuses this request for now")
				return true
			}
		}
		id := scene.keysOwnedBy("app", "node-c", 1)[0]
		batch := scene.client.NewBatch()
		if _, err := scene.bucket("app").In(batch).Insert(testContext(t), id, Doc{"Name": "Ada"}); err != nil {
			t.Fatal(err)
		}
		_, err := batch.Send(testContext(t))
		wantRefusal(t, err, ringwire.CodeUnavailable)
		batches := scene.members["node-a"].batches.Load() + scene.members["node-b"].batches.Load() + scene.members["node-c"].batches.Load()
		if batches != 1 {
			t.Fatalf("the members received %d batch frames, want 1: a batch is sent once", batches)
		}
		if !IsUnknownOutcome(fmt.Errorf("restore: the batch of %s: %w", id, err)) {
			t.Fatalf("IsUnknownOutcome(%v) = false, want true: the server answered UNAVAILABLE, which does not say nothing was written", err)
		}
	})
}

// TestAWriteThatAppliesAgainIsNotResentOnUnavailable: a pop, a take and an increment are resent
// after the three refusals that are decided at admission, and never after an answered
// UNAVAILABLE: that answer may already have applied the write, and a second send could apply it
// twice. The call ends at once with the unknown-outcome error, which still wraps the refusal.
func TestAWriteThatAppliesAgainIsNotResentOnUnavailable(t *testing.T) {
	writes := []struct {
		name string
		call func(ctx context.Context, scene *routeScene, id string, options ...CallOption) error
	}{
		{"pop", func(ctx context.Context, scene *routeScene, id string, options ...CallOption) error {
			_, err := scene.bucket("app").Pop(ctx, id, "Purchases", options...)
			return err
		}},
		{"take", func(ctx context.Context, scene *routeScene, id string, options ...CallOption) error {
			_, err := scene.bucket("app").Take(ctx, id, "Purchases", "book", options...)
			return err
		}},
		{"increment", func(ctx context.Context, scene *routeScene, id string, options ...CallOption) error {
			_, err := scene.bucket("app").Inc(ctx, id, "Purchases", "book", map[string]any{"n": int64(1)}, options...)
			return err
		}},
	}
	for _, write := range writes {
		t.Run(write.name, func(t *testing.T) {
			scene := newRouteScene(t)
			scene.client.retryWait = func(int) time.Duration { return 0 }
			scene.refuseKeyed("node-c", ringwire.CodeUnavailable, -1)
			id := scene.keysOwnedBy("app", "node-c", 1)[0]
			requestID := scene.client.NextRequestID()
			err := write.call(testContext(t), scene, id, WithRequestID(requestID))
			if err == nil || !strings.Contains(err.Error(), "may or may not have applied it") {
				t.Fatalf("the call returned %v, want the unknown-outcome error", err)
			}
			if want := fmt.Sprintf("WithRequestID(%x)", requestID); !strings.Contains(err.Error(), want) {
				t.Fatalf("the error does not name %s: %v", want, err)
			}
			wantRefusal(t, err, ringwire.CodeUnavailable)
			if !IsUnknownOutcome(fmt.Errorf("consume: %w", err)) {
				t.Fatalf("IsUnknownOutcome(%v) = false, want true", err)
			}
			if ids := scene.keyedIDs("node-c"); len(ids) != 1 {
				t.Fatalf("the owner received %d frames, want 1: a write that applies again is not resent after an answered UNAVAILABLE", len(ids))
			}
		})
	}
}

// TestAWriteThatAppliesAgainIsStillSentAgainAtAdmission: NO_QUORUM, LEASE_LAPSED and
// DECL_UNAVAILABLE are decided before the write takes effect, so a pop, a take and an increment
// keep resending after them, under the call's one request id.
func TestAWriteThatAppliesAgainIsStillSentAgainAtAdmission(t *testing.T) {
	codes := []ringwire.Code{ringwire.CodeNoQuorum, ringwire.CodeLeaseLapsed, ringwire.CodeDeclUnavailable}
	for _, code := range codes {
		t.Run(code.String(), func(t *testing.T) {
			scene := newRouteScene(t)
			scene.client.retryWait = func(int) time.Duration { return 0 }
			scene.refuseKeyed("node-c", code, 1)
			id := scene.keysOwnedBy("app", "node-c", 1)[0]
			requestID := scene.client.NextRequestID()
			if _, err := scene.bucket("app").Pop(testContext(t), id, "Purchases", WithRequestID(requestID)); err != nil {
				t.Fatalf("refused once %s and then answered, the pop returned %v, want success", code, err)
			}
			ids := scene.keyedIDs("node-c")
			if len(ids) != 2 {
				t.Fatalf("the owner received %d frames, want 2: the %s refusal and its one resend", len(ids), code)
			}
			oneID(t, ids)
		})
	}
}

// TestAPersistentUnavailableEndsUnknownAtTheDeadline: a write refused UNAVAILABLE until the
// caller's deadline is resent under its one request id while the deadline allows, and the caller
// then gets that refusal declared unknown, not a bare timeout and not a plain refusal: the server
// answered, but its answer does not say the write was not applied. A read that ends the same way
// stays the node's plain refusal, which says what to do.
func TestAPersistentUnavailableEndsUnknownAtTheDeadline(t *testing.T) {
	t.Run("one send, then the deadline", func(t *testing.T) {
		scene := newRouteScene(t)
		scene.client.retryWait = func(int) time.Duration { return 5 * time.Second }
		scene.refuseKeyed("node-c", ringwire.CodeUnavailable, -1)
		took, err := persistentInsert(t, scene, 150*time.Millisecond)
		if took < 100*time.Millisecond || took > time.Second {
			t.Fatalf("the call returned after %v, want about the 150 ms deadline", took)
		}
		checkUnknownWrite(t, err)
		if got := scene.loneAt("node-c"); got != 1 {
			t.Fatalf("the owner received %d keyed frames, want 1: the deadline ended the wait before a second send", got)
		}
	})
	t.Run("two sends, then the deadline", func(t *testing.T) {
		scene := newRouteScene(t)
		scene.client.retryWait = resendAtOnceThenWait
		scene.refuseKeyed("node-c", ringwire.CodeUnavailable, -1)
		_, err := persistentInsert(t, scene, 150*time.Millisecond)
		checkUnknownWrite(t, err)
		if got := scene.loneAt("node-c"); got != 2 {
			t.Fatalf("the owner received %d keyed frames, want 2: one send, its resend, then the deadline in the wait", got)
		}
	})
	t.Run("a read stays the refusal", func(t *testing.T) {
		scene := newRouteScene(t)
		scene.client.retryWait = resendAtOnceThenWait
		scene.refuseKeyed("node-c", ringwire.CodeUnavailable, -1)
		id := scene.keysOwnedBy("app", "node-c", 1)[0]
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		_, err := timedCall(t, 3*time.Second, func() error {
			_, err := scene.bucket("app").Get(ctx, id)
			return err
		})
		if errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("the read returned %v, want the node's refusal and not the context's error", err)
		}
		wantRefusal(t, err, ringwire.CodeUnavailable)
		if IsUnknownOutcome(fmt.Errorf("read: %w", err)) {
			t.Fatalf("IsUnknownOutcome(%v) = true, want false: a read has no effect to be unsure of", err)
		}
		if got := scene.loneAt("node-c"); got != 2 {
			t.Fatalf("the owner received %d keyed frames, want 2: a read is resent until the deadline", got)
		}
	})
}

// resendAtOnceThenWait sends the resend at once and then waits far longer than any deadline the
// tests set, so the deadline ends the waiting after exactly two sends instead of racing the
// second send's own read: a send the deadline cuts in flight is a different failure.
func resendAtOnceThenWait(failures int) time.Duration {
	if failures <= 1 {
		return 0
	}
	return 5 * time.Second
}

// persistentInsert sends one insert under a deadline of timeout, with the owner refusing every
// send, and returns how long the call took and its error.
func persistentInsert(t *testing.T, scene *routeScene, timeout time.Duration) (time.Duration, error) {
	t.Helper()
	id := scene.keysOwnedBy("app", "node-c", 1)[0]
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return timedCall(t, 3*time.Second, func() error {
		_, err := scene.bucket("app").Insert(ctx, id, Doc{"Name": "Ada"})
		return err
	})
}

// checkUnknownWrite checks that err is a write's answered UNAVAILABLE declared unknown, sending
// exactly the frames the scene recorded.
func checkUnknownWrite(t *testing.T, err error) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), "may or may not have applied it") {
		t.Fatalf("the call returned %v, want the unknown-outcome error", err)
	}
	wantRefusal(t, err, ringwire.CodeUnavailable)
	if !IsUnknownOutcome(fmt.Errorf("ingest: %w", err)) {
		t.Fatalf("IsUnknownOutcome(%v) = false, want true: an answered UNAVAILABLE may have applied the write", err)
	}
}

// TestAnUnknownUnavailableWriteNamesTheRequestIdToRetryWith: the caller can only repeat the
// write safely under the id the first send used, so the error must name it.
func TestAnUnknownUnavailableWriteNamesTheRequestIdToRetryWith(t *testing.T) {
	scene := newRouteScene(t)
	scene.client.retryWait = func(int) time.Duration { return 5 * time.Second }
	scene.refuseKeyed("node-c", ringwire.CodeUnavailable, -1)
	id := scene.keysOwnedBy("app", "node-c", 1)[0]
	requestID := scene.client.NextRequestID()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	_, err := scene.bucket("app").Insert(ctx, id, Doc{"Name": "Ada"}, WithRequestID(requestID))
	checkUnknownWrite(t, err)
	if want := fmt.Sprintf("WithRequestID(%x)", requestID); !strings.Contains(err.Error(), want) {
		t.Fatalf("the error does not name %s: %v", want, err)
	}
	idOfSends := scene.keyedIDs("node-c")
	if len(idOfSends) != 1 || idOfSends[0] != requestID {
		t.Fatalf("the send carried %x, want the caller's %x", idOfSends, requestID)
	}
}

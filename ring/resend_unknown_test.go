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
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// appliedReply is the RING_REPLY of a write that was applied.
func appliedReply(t *testing.T) []byte {
	t.Helper()
	found := true
	document, err := bson.Marshal(bson.D{{Key: "_id_", Value: "answered"}})
	if err != nil {
		t.Fatal(err)
	}
	reply, err := ringwire.EncodeRingReply(ringwire.RingReply{WriteOutcome: "applied", Found: &found, Elements: [][]byte{document}})
	if err != nil {
		t.Fatal(err)
	}
	return reply
}

// closeFirstThenApply makes the member close the connection under its first lone keyed frame,
// and answer every later one as applied.
func closeFirstThenApply(t *testing.T, member *sceneMember) {
	t.Helper()
	applied := appliedReply(t)
	var seen atomic.Int64
	member.setOnKeyed(func(conn *fakeConn, frame hoarddbwire.Frame) bool {
		if seen.Add(1) == 1 {
			_ = conn.raw.Close()
			return true
		}
		conn.reply(frame, applied)
		return true
	})
}

// TestALoneWriteWhoseConnectionEndedIsSentOnceMoreUnderTheSameID: the owner remembers the last
// request ids it applied, so one immediate resend of a lone keyed write under the same id is
// applied at most once. The call succeeds when the resend is answered.
func TestALoneWriteWhoseConnectionEndedIsSentOnceMoreUnderTheSameID(t *testing.T) {
	scene := newRouteScene(t)
	closeFirstThenApply(t, scene.members["node-c"])
	id := scene.keysOwnedBy("app", "node-c", 1)[0]
	requestID := scene.client.NextRequestID()
	if _, err := scene.bucket("app").Insert(testContext(t), id, Doc{"Name": "Ada"}, WithRequestID(requestID)); err != nil {
		t.Fatalf("a write whose connection ended and whose resend was answered returned %v, want success", err)
	}
	ids := scene.keyedIDs("node-c")
	if len(ids) != 2 {
		t.Fatalf("the owner received the write %d times, want 2 (the lost send and the resend)", len(ids))
	}
	if ids[0] != requestID || ids[1] != requestID {
		t.Fatalf("the two sends carried the ids %x and %x, want both %x", ids[0], ids[1], requestID)
	}
	if got := scene.loneTotal(); got != 2 {
		t.Fatalf("the members received the write %d times between them, want 2: the resend goes to the same owner", got)
	}
}

// TestAWriteWhoseResendIsAlsoLostIsNeverSentAThirdTime: a second unknown outcome ends the call
// with the unknown-outcome error, which names the request id to retry with.
func TestAWriteWhoseResendIsAlsoLostIsNeverSentAThirdTime(t *testing.T) {
	scene := newRouteScene(t)
	closeOnKeyed(scene.members["node-c"])
	id := scene.keysOwnedBy("app", "node-c", 1)[0]
	requestID := scene.client.NextRequestID()
	_, err := scene.bucket("app").Insert(testContext(t), id, Doc{"Name": "Ada"}, WithRequestID(requestID))
	var refusal *Error
	if err == nil || errors.As(err, &refusal) {
		t.Fatalf("a write both sends of which lost their connection returned %v, want the connection's error", err)
	}
	if got := scene.loneTotal(); got != 2 {
		t.Fatalf("the members received the write %d times between them, want 2", got)
	}
	if want := fmt.Sprintf("WithRequestID(%x)", requestID); !strings.Contains(err.Error(), want) {
		t.Fatalf("the error does not name %s: %v", want, err)
	}
}

// TestAWriteIsNotResentAfterTheCallersDeadline: the resend belongs to the call, so it ends with
// the call. A cancel that comes with the lost connection, and a deadline that passes with no
// answer, each leave the write sent once.
func TestAWriteIsNotResentAfterTheCallersDeadline(t *testing.T) {
	t.Run("cancelled with the connection", func(t *testing.T) {
		scene := newRouteScene(t)
		ctx, cancel := context.WithCancel(testContext(t))
		defer cancel()
		scene.members["node-c"].setOnKeyed(func(conn *fakeConn, _ hoarddbwire.Frame) bool {
			cancel()
			_ = conn.raw.Close()
			return true
		})
		id := scene.keysOwnedBy("app", "node-c", 1)[0]
		if _, err := scene.bucket("app").Insert(ctx, id, Doc{"Name": "Ada"}); err == nil {
			t.Fatal("a cancelled write reported success")
		}
		if got := scene.loneTotal(); got != 1 {
			t.Fatalf("the members received the write %d times, want 1: no resend after the call ended", got)
		}
	})
	t.Run("no answer before Options.RequestTimeout", func(t *testing.T) {
		scene := newRouteSceneWith(t, func(_ *routeScene, opts *Options) { opts.RequestTimeout = 300 * time.Millisecond })
		scene.members["node-c"].setOnKeyed(func(*fakeConn, hoarddbwire.Frame) bool { return true }) // never answers
		id := scene.keysOwnedBy("app", "node-c", 1)[0]
		_, err := timedCall(t, 5*time.Second, func() error {
			_, err := scene.bucket("app").Insert(context.Background(), id, Doc{"Name": "Ada"})
			return err
		})
		if err == nil {
			t.Fatal("a write nobody answered reported success")
		}
		if got := scene.loneTotal(); got != 1 {
			t.Fatalf("the members received the write %d times, want 1: no resend after the timeout", got)
		}
	})
}

// TestNoResendNeverSendsAWriteOfUnknownOutcomeAgain: Options.NoResend keeps its contract, a
// request frame goes out at most once.
func TestNoResendNeverSendsAWriteOfUnknownOutcomeAgain(t *testing.T) {
	scene := newRouteSceneWith(t, func(_ *routeScene, opts *Options) { opts.NoResend = true })
	closeFirstThenApply(t, scene.members["node-c"])
	id := scene.keysOwnedBy("app", "node-c", 1)[0]
	if _, err := scene.bucket("app").Insert(testContext(t), id, Doc{"Name": "Ada"}); err == nil {
		t.Fatal("with NoResend, a write whose connection ended reported success")
	}
	if got := scene.loneTotal(); got != 1 {
		t.Fatalf("with NoResend the members received the write %d times, want 1", got)
	}
}

// TestABatchWhoseConnectionEndedIsNotSentAgain: only a lone keyed write is resent. A batch is
// planned across members and keeps the strict unknown-outcome rule: one frame, the error returned.
func TestABatchWhoseConnectionEndedIsNotSentAgain(t *testing.T) {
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
	if _, err := batch.Send(testContext(t)); err == nil {
		t.Fatal("a batch whose connection ended reported success")
	}
	var frames int64
	for _, member := range scene.members {
		frames += member.batches.Load()
	}
	if frames != 1 {
		t.Fatalf("the members received %d batch frames, want 1: a batch is never sent again", frames)
	}
}

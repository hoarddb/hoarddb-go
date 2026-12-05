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

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// closeFirstThenRefuse makes the member close the connection under its first lone keyed frame
// and refuse every later one with code.
func closeFirstThenRefuse(member *sceneMember, code ringwire.Code) {
	var seen atomic.Int64
	member.setOnKeyed(func(conn *fakeConn, frame hoarddbwire.Frame) bool {
		if seen.Add(1) == 1 {
			_ = conn.raw.Close()
			return true
		}
		conn.refuse(frame, code, "the scene refuses the resend")
		return true
	})
}

// TestARefusedResendAfterALostSendIsAnUnknownOutcome: the first send of a write was lost with its
// connection, so it may have been applied, and the resend came back refused. A refusal such as
// DECL_UNAVAILABLE says "nothing was written", which is true of the resend only. The call ends at
// once with the unknown-outcome error (request id, "may have applied"), still wrapping the
// refusal for errors.As, and sends the write exactly twice: never a third time, whether the
// refusal is one that passes by itself or not. The error is the only path whose true answer comes
// from the *unknownOutcome term of IsUnknownOutcome alone: neither of its causes is a connection
// that ended.
func TestARefusedResendAfterALostSendIsAnUnknownOutcome(t *testing.T) {
	codes := []ringwire.Code{
		ringwire.CodeNoQuorum, ringwire.CodeDeclUnavailable, ringwire.CodeLeaseLapsed,
		ringwire.CodeNotOwner, ringwire.CodeStaleEpoch, ringwire.CodeSchemaNotCurrent,
	}
	writes := []struct {
		name string
		call func(ctx context.Context, scene *routeScene, id string, options ...CallOption) error
	}{
		{"insert, repeated until the deadline", func(ctx context.Context, scene *routeScene, id string, options ...CallOption) error {
			_, err := scene.bucket("app").Insert(ctx, id, Doc{"Name": "Ada"}, options...)
			return err
		}},
		{"push, repeated once", func(ctx context.Context, scene *routeScene, id string, options ...CallOption) error {
			_, err := scene.bucket("app").Push(ctx, id, "Purchases", Doc{"title": "book"}, options...)
			return err
		}},
	}
	for _, write := range writes {
		for _, code := range codes {
			t.Run(fmt.Sprintf("%s/%s", write.name, code), func(t *testing.T) {
				scene := newRouteScene(t)
				scene.client.retryWait = func(int) time.Duration { return 0 }
				closeFirstThenRefuse(scene.members["node-c"], code)
				id := scene.keysOwnedBy("app", "node-c", 1)[0]
				requestID := scene.client.NextRequestID()
				ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
				defer cancel()
				_, err := timedCall(t, 3*time.Second, func() error {
					return write.call(ctx, scene, id, WithRequestID(requestID))
				})
				if err == nil || !strings.Contains(err.Error(), "may or may not have applied it") {
					t.Fatalf("the call returned %v, want the unknown-outcome error", err)
				}
				if want := fmt.Sprintf("WithRequestID(%x)", requestID); !strings.Contains(err.Error(), want) {
					t.Fatalf("the error does not name %s: %v", want, err)
				}
				var refusal *Error
				if !errors.As(err, &refusal) || refusal.Code != code {
					t.Fatalf("the call returned %v, want it to wrap the %s refusal", err, code)
				}
				if !IsUnknownOutcome(fmt.Errorf("ingest: %w", err)) {
					t.Fatalf("IsUnknownOutcome(%v) = false, want true: the first send was lost, so the write may have been applied", err)
				}
				if got := len(scene.keyedIDs("node-c")); got != 2 {
					t.Fatalf("the owner received %d frames, want 2: the lost send and its one resend", got)
				}
			})
		}
	}
}

// TestAnUnknownOutcomeIsNotHiddenByTheCallersContext: endedByCallerContext hands back the refusal
// of an earlier attempt when the failure is the caller's own context and the request was never
// sent. An error that already carries the unknown outcome of a write is not that failure: its
// first send may have been applied, so the refusal must not replace it.
func TestAnUnknownOutcomeIsNotHiddenByTheCallersContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	resendNotMade := fmt.Errorf("the resend was not made: %w: %w", errNotSent, ctx.Err())
	write := ringwire.RingKeyedRequest{Op: ringwire.Op{Class: ringwire.OpInsert}}
	read := ringwire.RingKeyedRequest{Read: &ringwire.RingRead{}}

	if !endedByCallerContext(ctx, resendNotMade, write) {
		t.Fatal("a plain not-sent failure at the caller's cancel must still give way to the last refusal")
	}
	if !endedByCallerContext(ctx, resendNotMade, read) {
		t.Fatal("a read cut off by the caller's cancel must still give way to the last refusal")
	}
	lost := unknownWriteError(resendNotMade, [16]byte{1})
	if endedByCallerContext(ctx, lost, write) {
		t.Fatalf("an unknown-outcome error was replaced by the refusal of an earlier attempt: %v", lost)
	}
	if errors.Is(lost, context.Canceled) == false {
		t.Fatal("the unknown-outcome error must still wrap the cause")
	}
}

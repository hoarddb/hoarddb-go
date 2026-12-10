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
	"time"

	ringwire "github.com/hoarddb/hoarddb-wire"
)

// STOPPING is the refusal of a node in a clean stop. The node refuses it before it orders the write, so
// nothing was written and a resend under the same request id is safe for every write, a push, a pop, a
// take and an increment included. It rides the same backoff as UNAVAILABLE, and by meaning it adds
// not_applied to the trail of the call's attempts; it never says anything about an earlier attempt.

// TestStoppingIsResentForAnyWrite: a write refused STOPPING and then answered is sent again under its
// one request id and returns the answer.
func TestStoppingIsResentForAnyWrite(t *testing.T) {
	for _, write := range outcomeWrites {
		t.Run(write.name, func(t *testing.T) {
			scene := newRouteScene(t)
			scene.client.retryWait = func(int) time.Duration { return 0 }
			scene.scriptKeyed("node-c", "stopping", "stopping")
			id := scene.keysOwnedBy("app", "node-c", 1)[0]
			requestID := scene.client.NextRequestID()
			if err := write.callAtOwner(testContext(t), scene, id, WithRequestID(requestID)); err != nil {
				t.Fatalf("refused STOPPING twice and then answered, the %s returned %v, want success", write.name, err)
			}
			ids := scene.keyedIDs("node-c")
			if len(ids) != 3 {
				t.Fatalf("the owner received %d frames, want 3: two refusals and the send that was answered", len(ids))
			}
			for _, sent := range ids {
				if sent != requestID {
					t.Fatalf("the sends carried %x, want the call's one request id %x every time", ids, requestID)
				}
			}
		})
	}
}

// TestStoppingUntilTheDeadlineEndsAsTheRefusal: a node that stops for the whole deadline gives the caller
// its refusal, not an unknown outcome: every attempt was refused before it applied anything.
func TestStoppingUntilTheDeadlineEndsAsTheRefusal(t *testing.T) {
	scene := newRouteScene(t)
	scene.client.retryWait = resendAtOnceThenWait
	scene.scriptKeyedForever("node-c", "stopping")
	id := scene.keysOwnedBy("app", "node-c", 1)[0]
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	_, err := scene.bucket("app").Push(ctx, id, "Purchases", Doc{"title": "book"})
	wantRefusal(t, err, ringwire.CodeStopping)
	if IsUnknownOutcome(err) {
		t.Fatalf("the push returned %v, want the STOPPING refusal and not an unknown outcome", err)
	}
}

// TestStoppingAfterAnUnknownAttemptStaysUnknown: STOPPING says its own attempt wrote nothing and says
// nothing of the attempt before it, which left the outcome unknown.
func TestStoppingAfterAnUnknownAttemptStaysUnknown(t *testing.T) {
	scene := newRouteScene(t)
	script := []string{"unknown"}
	for range 1000 {
		script = append(script, "stopping")
	}
	scene.client.retryWait = resendAtOnceThenWait
	scene.scriptKeyed("node-c", script...)
	id := scene.keysOwnedBy("app", "node-c", 1)[0]
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	_, err := scene.bucket("app").Push(ctx, id, "Purchases", Doc{"title": "book"}, WithRequestID(scene.client.NextRequestID()))
	if !IsUnknownOutcome(err) {
		t.Fatalf("an unknown attempt and then STOPPING returned %v, want an unknown outcome", err)
	}
}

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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// wantRefusal checks that err is the server's refusal with code, as it came.
func wantRefusal(t *testing.T, err error, code ringwire.Code) {
	t.Helper()
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Code != code {
		t.Fatalf("the call returned %v, want the %s refusal", err, code)
	}
	if refusal.Message != "the scene refuses this request for now" {
		t.Fatalf("the refusal's message is %q, want the server's text unchanged", refusal.Message)
	}
}

// oneID checks that every id of ids is the same.
func oneID(t *testing.T, ids [][16]byte) {
	t.Helper()
	for _, id := range ids {
		if id != ids[0] {
			t.Fatalf("the sends of one call carried the request ids %x, want one id", ids)
		}
	}
}

// TestARequestSafeToRepeatIsSentAgainOnAPassingRefusal: a read, and a write that repeats to the
// same effect, is sent again by the driver after NO_QUORUM, LEASE_LAPSED, DECL_UNAVAILABLE and
// UNAVAILABLE, under its one request id, until it is answered.
func TestARequestSafeToRepeatIsSentAgainOnAPassingRefusal(t *testing.T) {
	insert := func(scene *routeScene, id string) error {
		_, err := scene.bucket("app").Insert(testContext(t), id, Doc{"Name": "Ada"})
		return err
	}
	get := func(scene *routeScene, id string) error {
		_, err := scene.bucket("app").Get(testContext(t), id)
		return err
	}
	cases := []struct {
		name string
		code ringwire.Code
		call func(scene *routeScene, id string) error
	}{
		{"an insert refused NO_QUORUM", ringwire.CodeNoQuorum, insert},
		{"an insert refused LEASE_LAPSED", ringwire.CodeLeaseLapsed, insert},
		{"an insert refused DECL_UNAVAILABLE", ringwire.CodeDeclUnavailable, insert},
		{"an insert refused UNAVAILABLE", ringwire.CodeUnavailable, insert},
		{"a get refused NO_QUORUM", ringwire.CodeNoQuorum, get},
		{"a get refused DECL_UNAVAILABLE", ringwire.CodeDeclUnavailable, get},
		{"a get refused UNAVAILABLE", ringwire.CodeUnavailable, get},
	}
	for _, row := range cases {
		t.Run(row.name, func(t *testing.T) {
			scene := newRouteScene(t)
			scene.refuseKeyed("node-c", row.code, 3)
			if err := row.call(scene, scene.keysOwnedBy("app", "node-c", 1)[0]); err != nil {
				t.Fatalf("refused three times and then answered, the call returned %v, want success", err)
			}
			ids := scene.keyedIDs("node-c")
			if len(ids) != 4 {
				t.Fatalf("the owner received %d keyed frames, want 4: three refused and the one that was answered", len(ids))
			}
			oneID(t, ids)
		})
	}
}

// TestAWriteThatAppliesAgainIsSentAgainOnceOnly: a push would apply twice if the owner's dedupe
// window lost the first send, so it is sent again once and then the refusal goes to the caller.
func TestAWriteThatAppliesAgainIsSentAgainOnceOnly(t *testing.T) {
	scene := newRouteScene(t)
	scene.refuseKeyed("node-c", ringwire.CodeNoQuorum, 5)
	_, err := scene.bucket("app").Push(testContext(t), scene.keysOwnedBy("app", "node-c", 1)[0], "Purchases", Doc{"title": "book"})
	wantRefusal(t, err, ringwire.CodeNoQuorum)
	if ids := scene.keyedIDs("node-c"); len(ids) != 2 {
		t.Fatalf("the owner received the push %d times, want exactly 2", len(ids))
	}
}

// warmedScene is a scene whose Client already holds the view, the bucket's header and a
// connection to node-c, so a call timed afterwards spends its time on its own frames only.
func warmedScene(t *testing.T) (*routeScene, string) {
	t.Helper()
	scene := newRouteScene(t)
	id := scene.keysOwnedBy("app", "node-c", 1)[0]
	_, err := scene.bucket("app").Get(testContext(t), id)
	wantFakeRefusal(t, err)
	return scene, id
}

// timedCall runs call on its own goroutine and fails the test when it has not returned within
// limit, so a call that waits too long fails here and not by the timeout of the whole run.
func timedCall(t *testing.T, limit time.Duration, call func() error) (time.Duration, error) {
	t.Helper()
	returned := make(chan error, 1)
	started := time.Now()
	go func() { returned <- call() }()
	select {
	case err := <-returned:
		return time.Since(started), err
	case <-time.After(limit):
		t.Fatalf("the call had not returned after %v", limit)
		return 0, nil
	}
}

// TestTheRetryStopsAtTheCallersDeadline: the caller's deadline bounds the whole call, the wait
// before the next send included. The wait is made far longer than the deadline, so the call can
// only return in time by leaving the wait when the deadline comes, and it returns the last
// refusal.
func TestTheRetryStopsAtTheCallersDeadline(t *testing.T) {
	scene, id := warmedScene(t)
	scene.client.retryWait = func(int) time.Duration { return 5 * time.Second }
	scene.refuseKeyed("node-c", ringwire.CodeNoQuorum, -1)
	before := len(scene.keyedIDs("node-c"))
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	took, err := timedCall(t, 300*time.Millisecond, func() error {
		_, err := scene.bucket("app").Get(ctx, id)
		return err
	})
	wantRefusal(t, err, ringwire.CodeNoQuorum)
	if took < 100*time.Millisecond {
		t.Fatalf("the call returned after %v, want it to wait for its 150 ms deadline", took)
	}
	if frames := len(scene.keyedIDs("node-c")) - before; frames != 1 {
		t.Fatalf("the owner received %d frames, want 1: the wait before the second is longer than the deadline", frames)
	}
}

// TestTheRetryStopsAtTheCallersDeadlineWithTheRealWait: the same with the driver's own random
// wait, many times over, because one lucky short wait would hide a wait that ignores the deadline.
func TestTheRetryStopsAtTheCallersDeadlineWithTheRealWait(t *testing.T) {
	scene, id := warmedScene(t)
	scene.refuseKeyed("node-c", ringwire.CodeNoQuorum, -1)
	for round := 1; round <= 25; round++ {
		before := len(scene.keyedIDs("node-c"))
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		took, err := timedCall(t, 300*time.Millisecond, func() error {
			_, err := scene.bucket("app").Get(ctx, id)
			return err
		})
		cancel()
		wantRefusal(t, err, ringwire.CodeNoQuorum)
		if errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("round %d: the error matches context.DeadlineExceeded, want the refusal alone: %v", round, err)
		}
		if took < 100*time.Millisecond {
			t.Fatalf("round %d: the call returned after %v, want it to use its 150 ms", round, took)
		}
		// Usually two or three: the first wait is below 100 ms. One is possible on a slow host.
		if frames := len(scene.keyedIDs("node-c")) - before; frames < 1 || frames > 20 {
			t.Fatalf("round %d: the owner received %d frames in 150 ms, want a few and no flood", round, frames)
		}
	}
}

// refuseOnceThenStayQuiet makes node-c refuse the first keyed frame with NO_QUORUM and never
// answer the ones after it, so the second send of a call can only end by the caller's deadline.
func refuseOnceThenStayQuiet(scene *routeScene) {
	var frames atomic.Int64
	scene.members["node-c"].setOnKeyed(func(conn *fakeConn, frame hoarddbwire.Frame) bool {
		if frames.Add(1) == 1 {
			conn.refuse(frame, ringwire.CodeNoQuorum, "the scene refuses this request for now")
		}
		return true
	})
}

// TestTheDeadlineDuringTheSecondSendOfAReadReturnsTheLastRefusal: the deadline that comes while a
// repeated read waits for its answer ends the call with the refusal the previous send got, as one
// that comes during the wait does, and not with the context's own error: the refusal names what
// the node is doing. Deterministic: the second send is never answered.
func TestTheDeadlineDuringTheSecondSendOfAReadReturnsTheLastRefusal(t *testing.T) {
	scene, id := warmedScene(t)
	scene.client.retryWait = func(int) time.Duration { return 0 }
	refuseOnceThenStayQuiet(scene)
	before := len(scene.keyedIDs("node-c"))
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, err := timedCall(t, 3*time.Second, func() error {
		_, err := scene.bucket("app").Get(ctx, id)
		return err
	})
	wantRefusal(t, err, ringwire.CodeNoQuorum)
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the error matches context.DeadlineExceeded, want the refusal alone: %v", err)
	}
	if frames := len(scene.keyedIDs("node-c")) - before; frames != 2 {
		t.Fatalf("the owner received %d frames, want 2: the refused one and the one the deadline cut off", frames)
	}
}

// TestTheDeadlineDuringTheSecondSendOfAWriteIsAnUnknownOutcome: a write whose second send was cut
// off by the deadline may have been applied by it, so the refusal of the first send is not the
// answer: the error says the outcome is unknown and names the request id.
func TestTheDeadlineDuringTheSecondSendOfAWriteIsAnUnknownOutcome(t *testing.T) {
	scene, id := warmedScene(t)
	scene.client.retryWait = func(int) time.Duration { return 0 }
	refuseOnceThenStayQuiet(scene)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, err := timedCall(t, 3*time.Second, func() error {
		_, err := scene.bucket("app").Insert(ctx, id, Doc{"Name": "Ada"})
		return err
	})
	if err == nil || !strings.Contains(err.Error(), "may or may not have applied it") {
		t.Fatalf("the call returned %v, want the unknown-outcome error", err)
	}
	var refusal *Error
	if errors.As(err, &refusal) {
		t.Fatalf("the call returned the refusal %v of the first send, which says nothing of the second", err)
	}
}

// TestTheCallersCancelBeforeTheNextSendReturnsTheLastRefusal: the caller's context ends just as the
// driver has the refusal in hand and the wait before the next send is over (retryWait cancels and
// returns 0), so the wait's select has two ready cases and picks one at random. Whichever it
// picks, the call returns the refusal and never the error of a send that was not made. Rounds,
// because the pick is random: with the fault in place each round fails about half the time.
func TestTheCallersCancelBeforeTheNextSendReturnsTheLastRefusal(t *testing.T) {
	scene, id := warmedScene(t)
	scene.refuseKeyed("node-c", ringwire.CodeNoQuorum, -1)
	for round := 1; round <= 40; round++ {
		ctx, cancel := context.WithCancel(context.Background())
		scene.client.retryWait = func(int) time.Duration {
			cancel() // the refusal is in hand: the next send has not started
			return 0
		}
		_, err := timedCall(t, 3*time.Second, func() error {
			_, err := scene.bucket("app").Get(ctx, id)
			return err
		})
		cancel()
		if errors.Is(err, context.Canceled) {
			t.Fatalf("round %d: the error matches context.Canceled, want the refusal alone: %v", round, err)
		}
		wantRefusal(t, err, ringwire.CodeNoQuorum)
	}
}

// TestACancelDuringTheWaitReturnsTheLastRefusalAtOnce: a caller that cancels while the driver is
// waiting to send again is released at once, with the server's last refusal.
func TestACancelDuringTheWaitReturnsTheLastRefusalAtOnce(t *testing.T) {
	scene, id := warmedScene(t)
	scene.client.retryWait = func(int) time.Duration { return 5 * time.Second }
	scene.refuseKeyed("node-c", ringwire.CodeLeaseLapsed, -1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	time.AfterFunc(50*time.Millisecond, cancel)
	took, err := timedCall(t, 300*time.Millisecond, func() error {
		_, err := scene.bucket("app").Insert(ctx, id, Doc{"Name": "Ada"})
		return err
	})
	wantRefusal(t, err, ringwire.CodeLeaseLapsed)
	if errors.Is(err, context.Canceled) {
		t.Fatalf("the error matches context.Canceled, want the refusal alone: %v", err)
	}
	if took < 40*time.Millisecond {
		t.Fatalf("the call returned after %v, before it was cancelled at 50 ms", took)
	}
}

// TestACallWithNoDeadlineIsBoundedByTheRequestTimeout: a call whose context has no deadline gets
// Options.RequestTimeout for the whole call, so the driver's own waiting always ends.
func TestACallWithNoDeadlineIsBoundedByTheRequestTimeout(t *testing.T) {
	scene := newRouteSceneWith(t, func(_ *routeScene, opts *Options) { opts.RequestTimeout = 500 * time.Millisecond })
	scene.refuseKeyed("node-c", ringwire.CodeNoQuorum, -1)
	id := scene.keysOwnedBy("app", "node-c", 1)[0]
	// On its own goroutine with a bound: without the timeout the driver would send for ever.
	took, err := timedCall(t, 3*time.Second, func() error {
		_, err := scene.bucket("app").Get(context.Background(), id)
		return err
	})
	wantRefusal(t, err, ringwire.CodeNoQuorum)
	if took < 400*time.Millisecond || took > 2*time.Second {
		t.Fatalf("the call returned after %v, want about Options.RequestTimeout (500 ms)", took)
	}
}

// TestAnotherRefusalIsNeverSentAgain: every refusal but the four that pass by themselves goes
// back to the caller after one frame.
func TestAnotherRefusalIsNeverSentAgain(t *testing.T) {
	codes := []ringwire.Code{ringwire.CodeOwnerDown, ringwire.CodeNotOwner, ringwire.CodeStaleEpoch,
		ringwire.CodeNotFound, ringwire.CodeInvalidArgument}
	for _, code := range codes {
		t.Run(code.String(), func(t *testing.T) {
			scene := newRouteScene(t)
			scene.refuseKeyed("node-c", code, -1)
			_, err := scene.bucket("app").Insert(testContext(t), scene.keysOwnedBy("app", "node-c", 1)[0], Doc{"Name": "Ada"})
			wantRefusal(t, err, code)
			if got := scene.loneTotal(); got != 1 {
				t.Fatalf("the members received the request %d times between them, want 1", got)
			}
		})
	}
}

// TestAPermanentNoQuorumReturnsTheLastRefusalUnchangedAfterTheDeadline: when the deadline ends the
// waiting, the caller gets the server's last refusal, which names what the node is doing and the
// fix, and not a bare deadline error.
func TestAPermanentNoQuorumReturnsTheLastRefusalUnchangedAfterTheDeadline(t *testing.T) {
	scene := newRouteScene(t)
	scene.refuseKeyed("node-c", ringwire.CodeNoQuorum, -1)
	ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
	defer cancel()
	_, err := scene.bucket("app").Insert(ctx, scene.keysOwnedBy("app", "node-c", 1)[0], Doc{"Name": "Ada"})
	wantRefusal(t, err, ringwire.CodeNoQuorum)
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the error matches context.DeadlineExceeded, want the refusal alone: %v", err)
	}
}

// TestARetriedCallGoesToTheNodeThatRefusedIt: every send of a retried call takes the route again,
// which with an unchanged view is the node that refused it, not the dialled node.
func TestARetriedCallGoesToTheNodeThatRefusedIt(t *testing.T) {
	scene := newRouteScene(t)
	scene.refuseKeyed("node-c", ringwire.CodeNoQuorum, 2)
	if _, err := scene.bucket("app").Get(testContext(t), scene.keysOwnedBy("app", "node-c", 1)[0]); err != nil {
		t.Fatal(err)
	}
	if c, a := scene.loneAt("node-c"), scene.loneAt("node-a"); c != 3 || a != 0 {
		t.Fatalf("node-c received %d keyed frames and the dialled node-a %d, want 3 and 0", c, a)
	}
}

// TestARetryAfterAFallbackGoesToTheFallbackNode: a call that fell back to another node because its
// owner could not be dialled is sent again, after a refusal, to that node, under the same id.
func TestARetryAfterAFallbackGoesToTheFallbackNode(t *testing.T) {
	scene := newRouteScene(t)
	scene.stop("node-c")
	scene.refuseKeyed("node-a", ringwire.CodeLeaseLapsed, 1)
	if _, err := scene.bucket("app").Insert(testContext(t), scene.keysOwnedBy("app", "node-c", 1)[0], Doc{"Name": "Ada"}); err != nil {
		t.Fatal(err)
	}
	ids := scene.keyedIDs("node-a")
	if len(ids) != 2 {
		t.Fatalf("the fallback node received %d keyed frames, want 2: the refused one and the answered one", len(ids))
	}
	oneID(t, ids)
}

// TestALeaseLapsedRefusalWakesTheTopologyPoll: LEASE_LAPSED says the cluster is electing an owner
// for the slot, so the view may be about to change and the Client asks at once.
func TestALeaseLapsedRefusalWakesTheTopologyPoll(t *testing.T) {
	scene := newRouteScene(t) // pollEvery stays at two minutes
	scene.refuseKeyed("node-c", ringwire.CodeLeaseLapsed, 1)
	if _, err := scene.bucket("app").Get(testContext(t), scene.keysOwnedBy("app", "node-c", 1)[0]); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, time.Second, "the dialled node saw no second topology request after a LEASE_LAPSED refusal", func() bool {
		return len(scene.topologyAsked("node-a")) >= 2
	})
}

// TestAWriteOfUnknownOutcomeIsNotRetriedAfterARefusal: the refusal retry never follows a
// connection failure. A write that was refused once and whose second attempt lost its connection
// may have been applied by that attempt. That attempt sends it once more at once (its one
// resend), and when that is lost too the error is returned and the write is not sent again.
func TestAWriteOfUnknownOutcomeIsNotRetriedAfterARefusal(t *testing.T) {
	scene := newRouteScene(t)
	frames := 0
	scene.members["node-c"].setOnKeyed(func(conn *fakeConn, frame hoarddbwire.Frame) bool {
		frames++ // one connection at a time (PoolSize 1), so the member serves these in turn
		if frames == 1 {
			conn.refuse(frame, ringwire.CodeNoQuorum, "the scene refuses this request for now")
			return true
		}
		_ = conn.raw.Close()
		return true
	})
	_, err := scene.bucket("app").Insert(testContext(t), scene.keysOwnedBy("app", "node-c", 1)[0], Doc{"Name": "Ada"})
	var refusal *Error
	if err == nil || errors.As(err, &refusal) {
		t.Fatalf("the call returned %v, want the error of the connection that ended", err)
	}
	if got := scene.loneTotal(); got != 3 {
		t.Fatalf("the members received the write %d times between them, want 3: the refused send, the one whose connection ended and its one resend", got)
	}
}

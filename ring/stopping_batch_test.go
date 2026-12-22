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
	"testing"
	"time"

	ringwire "github.com/hoarddb/hoarddb-wire"
)

// A batch frame answered STOPPING is sent again as a keyed write is: under the frame's one request id,
// with the same backoff, until the call's deadline. STOPPING is refused before the operation is
// ordered, so it says that operation wrote nothing; the frame is resent only when no other answer of
// the frame leaves an outcome unknown, and the operations that applied answer Deduped.

// TestABatchFrameRefusedStoppingIsResentUnderItsID: a frame refused STOPPING whole, twice, is sent a
// third time under the same request id and its answers are returned.
func TestABatchFrameRefusedStoppingIsResentUnderItsID(t *testing.T) {
	scene := newRouteScene(t)
	scene.client.retryWait = func(int) time.Duration { return 0 }
	whole := []batchAnswer{{word: "stopping", frame: true, isError: true}}
	sent := scene.scriptBatch(whole, whole)
	result, err := batchOfThree(t, scene).Send(testContext(t))
	if err != nil {
		t.Fatalf("Send returned %v, want success after the frame was refused STOPPING twice", err)
	}
	if result.Outcome != "ok" {
		t.Fatalf("the outcome is %q, want ok", result.Outcome)
	}
	ids := sent()
	if len(ids) != 3 || ids[0] != ids[1] || ids[1] != ids[2] {
		t.Fatalf("the owner received the frame ids %x, want one id three times", ids)
	}
}

// TestABatchWhoseOperationsAreRefusedStoppingIsResent: operations refused STOPPING beside one that
// applied: the frame is sent again under its id, and the applied one answers Deduped.
func TestABatchWhoseOperationsAreRefusedStoppingIsResent(t *testing.T) {
	scene := newRouteScene(t)
	scene.client.retryWait = func(int) time.Duration { return 0 }
	applied := ringwire.RingReply{WriteOutcome: "applied"}
	sent := scene.scriptBatch(
		[]batchAnswer{answerReply(applied), answerWord("stopping"), answerWord("stopping")},
		[]batchAnswer{answerReply(ringwire.RingReply{WriteOutcome: "applied", Deduped: true}), answerReply(applied), answerReply(applied)},
	)
	result, err := batchOfThree(t, scene).Send(testContext(t))
	if err != nil {
		t.Fatalf("Send returned %v, want success after the resend", err)
	}
	for position, answer := range result.Answers {
		if answer.Err != nil {
			t.Fatalf("operation %d carries %v, want an answer", position, answer.Err)
		}
	}
	if !result.Answers[0].Write.Deduped {
		t.Fatal("the operation that applied on the first send does not answer Deduped")
	}
	ids := sent()
	if len(ids) != 2 || ids[0] != ids[1] {
		t.Fatalf("the owner received the frame ids %x, want one id twice", ids)
	}
}

// TestABatchWithStoppingAndAnUnknownOperationIsNotResent: STOPPING says nothing about another
// operation whose UNAVAILABLE says unknown, applied or nothing (an older node), so the frame is not
// sent blindly again.
func TestABatchWithStoppingAndAnUnknownOperationIsNotResent(t *testing.T) {
	for _, word := range []string{"unknown", "applied", ""} {
		t.Run("unavailable "+word, func(t *testing.T) {
			scene := newRouteScene(t)
			scene.client.retryWait = func(int) time.Duration { return 0 }
			sent := scene.scriptBatch([]batchAnswer{answerWord("stopping"), answerWord(word), answerReply(ringwire.RingReply{WriteOutcome: "applied"})})
			result, err := batchOfThree(t, scene).Send(testContext(t))
			if err != nil {
				t.Fatalf("Send returned %v, want the per-operation answers", err)
			}
			if got := len(sent()); got != 1 {
				t.Fatalf("the owner received %d frames, want 1", got)
			}
			wantRefusal(t, result.Answers[0].Err, ringwire.CodeStopping)
			wantRefusal(t, result.Answers[1].Err, ringwire.CodeUnavailable)
		})
	}
}

// TestABatchRefusedStoppingUntilTheDeadlineEndsAsTheRefusal: every send was refused before it applied
// anything, so the caller gets STOPPING, not an unknown outcome.
func TestABatchRefusedStoppingUntilTheDeadlineEndsAsTheRefusal(t *testing.T) {
	scene := newRouteScene(t)
	scene.client.retryWait = resendAtOnceThenWait
	whole := []batchAnswer{{word: "stopping", frame: true, isError: true}}
	script := make([][]batchAnswer, 1000)
	for at := range script {
		script[at] = whole
	}
	sent := scene.scriptBatch(script...)
	batch := batchOfThree(t, scene)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	_, err := batch.Send(ctx)
	wantRefusal(t, err, ringwire.CodeStopping)
	if IsUnknownOutcome(err) {
		t.Fatalf("Send returned %v, want the STOPPING refusal and not an unknown outcome", err)
	}
	if got := len(sent()); got < 2 {
		t.Fatalf("the owner received %d frames, want the frame sent again while the deadline allowed", got)
	}
}

// TestABatchRefusedStoppingGoesToTheNewOwner: the stopping node leaves the view while it refuses; the
// frame is sent again, whole and under its id, to a node of the new view (which forwards), as a keyed write takes its
// route again on every attempt.
func TestABatchRefusedStoppingGoesToTheNewOwner(t *testing.T) {
	scene := newRouteScene(t)
	// The poll that drops node-c lands during the backoff before the resend.
	scene.client.retryWait = func(int) time.Duration {
		scene.client.replaceView(scene.topologyWithout(scene.topology, "node-c"))
		return 0
	}
	log := answerBatches(t, scene, func(member string, _ int, ids []string) ([]ringwire.RingAnswer, *ringwire.RingError) {
		if member == "node-c" {
			return nil, &ringwire.RingError{Code: ringwire.CodeStopping, Message: "node-c is stopping"}
		}
		return appliedAll(ids), nil
	})
	result, err := batchOfThree(t, scene).Send(testContext(t))
	if err != nil {
		t.Fatalf("Send returned %v, want success from the new owner", err)
	}
	if result.Outcome != "ok" {
		t.Fatalf("the outcome is %q, want ok", result.Outcome)
	}
	refused := log.framesAt("node-c")
	if len(refused) != 1 {
		t.Fatalf("node-c received %d frames, want 1", len(refused))
	}
	if log.total() != 2 {
		t.Fatalf("the members received %d frames, want 2: the refusal and the resend", log.total())
	}
	for _, frame := range log.frames {
		if frame.id != refused[0].id || len(frame.ids) != 3 {
			t.Fatalf("the frames were %v, want the one frame of three resent whole under its id", log.frames)
		}
	}
}

// TestABatchOperationAppliedThenRefusedStoppingSaysApplied: an operation applied on the first send
// and refused STOPPING on every resend (a node may refuse before it reads the dedupe entry) answers
// STOPPING with Outcome applied, as a keyed write does (foldTrail), never a bare STOPPING that reads
// as not written. Its siblings, which never applied, keep the bare refusal.
func TestABatchOperationAppliedThenRefusedStoppingSaysApplied(t *testing.T) {
	scene := newRouteScene(t)
	scene.client.retryWait = resendAtOnceThenWait
	refused := []batchAnswer{answerWord("stopping"), answerWord("stopping"), answerWord("stopping")}
	script := [][]batchAnswer{{answerReply(ringwire.RingReply{WriteOutcome: "applied"}), answerWord("stopping"), answerWord("stopping")}}
	for len(script) < 1000 {
		script = append(script, refused)
	}
	scene.scriptBatch(script...)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	result, err := batchOfThree(t, scene).Send(ctx)
	if err != nil {
		t.Fatalf("Send returned %v, want the per-operation answers", err)
	}
	var refusal *Error
	if !errors.As(result.Answers[0].Err, &refusal) || refusal.Code != ringwire.CodeStopping || refusal.Outcome != ringwire.WriteApplied {
		t.Fatalf("the applied operation answers %v, want STOPPING with Outcome applied", result.Answers[0].Err)
	}
	for _, answer := range result.Answers[1:] {
		wantRefusal(t, answer.Err, ringwire.CodeStopping)
		if errors.As(answer.Err, &refusal) && refusal.Outcome == ringwire.WriteApplied {
			t.Fatalf("an operation that never applied answers %v, want the bare STOPPING", answer.Err)
		}
	}
}

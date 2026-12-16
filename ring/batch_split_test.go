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
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// seenBatch is one batch frame a scene member received.
type seenBatch struct {
	member  string
	id      [16]byte
	ids     []string // the document ids of its operations, in frame order
	payload []byte
}

func (s seenBatch) String() string { return fmt.Sprintf("%s:%x%v", s.member, s.id[:2], s.ids) }

// batchLog records the batch frames of a routeScene and answers them.
type batchLog struct {
	lock   sync.Mutex
	frames []seenBatch
}

// framesAt is the frames memberID received, in arrival order.
func (l *batchLog) framesAt(memberID string) []seenBatch {
	l.lock.Lock()
	defer l.lock.Unlock()
	var found []seenBatch
	for _, frame := range l.frames {
		if frame.member == memberID {
			found = append(found, frame)
		}
	}
	return found
}

func (l *batchLog) total() int {
	l.lock.Lock()
	defer l.lock.Unlock()
	return len(l.frames)
}

// answerBatches makes every member of the scene record each batch frame and answer it with
// answer(member, nth frame of that member, ids). answer returns the per-operation answers, or nil
// to end the connection under the frame without an answer. A non-nil error is a refusal of the
// whole frame.
func answerBatches(t *testing.T, scene *routeScene,
	answer func(member string, nth int, ids []string) (answers []ringwire.RingAnswer, refusal *ringwire.RingError)) *batchLog {
	t.Helper()
	log := &batchLog{}
	for name, member := range scene.members {
		member.onBatch = func(conn *fakeConn, frame hoarddbwire.Frame) bool {
			request, err := ringwire.DecodeRingBatch(frame.Payload)
			if err != nil {
				t.Errorf("decoding a batch frame: %v", err)
				return true
			}
			ids := make([]string, len(request.Ops))
			for position, op := range request.Ops {
				ids[position] = decodeID(op.EncID)
			}
			log.lock.Lock()
			log.frames = append(log.frames, seenBatch{member: name, id: frame.ID, ids: ids, payload: slices.Clone(frame.Payload)})
			nth := 0
			for _, seen := range log.frames {
				if seen.member == name {
					nth++
				}
			}
			log.lock.Unlock()
			answers, refusal := answer(name, nth, ids)
			switch {
			case refusal != nil:
				conn.refuse(frame, refusal.Code, refusal.Message)
			case answers == nil:
				_ = conn.raw.Close()
			default:
				outcome := "ok"
				for _, one := range answers {
					if one.Error != nil {
						outcome = "partial"
					}
				}
				payload, err := ringwire.EncodeRingReply(ringwire.RingReply{Outcome: outcome, Answers: answers})
				if err != nil {
					t.Errorf("encoding a batch reply: %v", err)
				}
				conn.reply(frame, payload)
			}
			return true
		}
	}
	return log
}

// appliedAll answers every operation of a frame as applied.
func appliedAll(ids []string) []ringwire.RingAnswer {
	answers := make([]ringwire.RingAnswer, len(ids))
	for position := range ids {
		applied := ringwire.RingReply{WriteOutcome: "applied"}
		answers[position] = ringwire.RingAnswer{Reply: &applied}
	}
	return answers
}

// echoRefusals answers every operation with a refusal whose message is the document id, so a test
// can read which operation an answer belongs to.
func echoRefusals(ids []string) []ringwire.RingAnswer {
	answers := make([]ringwire.RingAnswer, len(ids))
	for position, id := range ids {
		answers[position] = ringwire.RingAnswer{Error: &ringwire.RingError{Code: ringwire.CodeInvalidArgument, Message: id}}
	}
	return answers
}

func okEverywhere(_ string, _ int, ids []string) ([]ringwire.RingAnswer, *ringwire.RingError) {
	return appliedAll(ids), nil
}

// queueUpserts queues one upsert per id on the scene's bucket in app and returns the batch.
func queueUpserts(t *testing.T, scene *routeScene, ids []string) *Batch {
	t.Helper()
	batch := scene.client.NewBatch()
	bucket := scene.bucket("app").In(batch)
	for _, id := range ids {
		if _, err := bucket.Upsert(testContext(t), id, Doc{"Name": id}); err != nil {
			t.Fatalf("queuing %s: %v", id, err)
		}
	}
	return batch
}

// ownedKeys is n keys of app owned by node-a and n owned by node-c, interleaved: a0 c0 a1 c1 ...
func ownedKeys(scene *routeScene, n int) (all, ofA, ofC []string) {
	ofA, ofC = scene.keysOwnedBy("app", "node-a", n), scene.keysOwnedBy("app", "node-c", n)
	for position := range n {
		all = append(all, ofA[position], ofC[position])
	}
	return all, ofA, ofC
}

func TestBatchSplitsIntoOneFramePerOwner(t *testing.T) {
	scene := newRouteScene(t)
	log := answerBatches(t, scene, okEverywhere)
	all, ofA, ofC := ownedKeys(scene, 3)
	result, err := queueUpserts(t, scene, all).Send(testContext(t))
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != "ok" || len(result.Answers) != 6 {
		t.Fatalf("result %+v", result)
	}
	for _, member := range []struct {
		name string
		want []string
	}{{"node-a", ofA}, {"node-b", nil}, {"node-c", ofC}} {
		frames := log.framesAt(member.name)
		switch {
		case member.want == nil && len(frames) != 0:
			t.Fatalf("%s received %d batch frames, want none: it owns none of the keys", member.name, len(frames))
		case member.want != nil && (len(frames) != 1 || !slices.Equal(frames[0].ids, member.want)):
			t.Fatalf("%s received %+v, want one frame of %v: the keys it owns, in the order queued", member.name, frames, member.want)
		}
	}
	if a, c := log.framesAt("node-a")[0].id, log.framesAt("node-c")[0].id; a == c {
		t.Fatalf("both frames carry request id %x: each owner frame needs its own", a)
	}
}

func TestBatchSplitKeepsTheCallersOrder(t *testing.T) {
	scene := newRouteScene(t)
	log := answerBatches(t, scene, func(_ string, _ int, ids []string) ([]ringwire.RingAnswer, *ringwire.RingError) {
		return echoRefusals(ids), nil
	})
	all, _, _ := ownedKeys(scene, 4)
	// Interleave differently from the owners' own order: reverse, so the answers of one frame
	// are not adjacent and not ascending.
	slices.Reverse(all)
	result, err := queueUpserts(t, scene, all).Send(testContext(t))
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != "partial" || log.total() != 2 {
		t.Fatalf("outcome %q after %d frames, want partial after 2 (one per owner)", result.Outcome, log.total())
	}
	for position, id := range all {
		var refusal *Error
		if !errors.As(result.Answers[position].Err, &refusal) || refusal.Message != id {
			t.Fatalf("answer %d is %v, want the answer of operation %d (%s)", position, result.Answers[position].Err, position, id)
		}
	}
}

func TestBatchWithOneOwnerIsOneFrameToThatOwner(t *testing.T) {
	scene := newRouteScene(t)
	log := answerBatches(t, scene, okEverywhere)
	_, _, ofC := ownedKeys(scene, 3)
	if _, err := queueUpserts(t, scene, ofC).Send(testContext(t)); err != nil {
		t.Fatal(err)
	}
	if log.total() != 1 || len(log.framesAt("node-c")) != 1 {
		t.Fatalf("frames %+v, want exactly one, at node-c, the owner of every key", log.frames)
	}
}

func TestBatchSplitRefusesAPinnedRequestIDBeforeSending(t *testing.T) {
	scene := newRouteScene(t)
	log := answerBatches(t, scene, okEverywhere)
	all, _, ofC := ownedKeys(scene, 2)
	pinned := [16]byte{9, 9, 9}
	_, err := queueUpserts(t, scene, all).Send(testContext(t), WithRequestID(pinned))
	if err == nil {
		t.Fatal("a split batch with a pinned request id was sent")
	}
	for _, want := range []string{"WithRequestID", "2 nodes", "one owner's operations per Batch", "drop WithRequestID"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("the refusal %q does not say %q", err, want)
		}
	}
	if log.total() != 0 {
		t.Fatalf("%d frames were sent before the refusal", log.total())
	}
	// One owner, one frame: the pinned id is the frame's id, as before.
	if _, err := queueUpserts(t, scene, ofC).Send(testContext(t), WithRequestID(pinned)); err != nil {
		t.Fatal(err)
	}
	if frames := log.framesAt("node-c"); len(frames) != 1 || frames[0].id != pinned {
		t.Fatalf("frames %+v, want one frame under the pinned id", frames)
	}
}

func TestBatchSplitResendsAnIdenticalFrameToTheSameNode(t *testing.T) {
	scene := newRouteScene(t)
	log := answerBatches(t, scene, func(member string, nth int, ids []string) ([]ringwire.RingAnswer, *ringwire.RingError) {
		if member == "node-c" && nth == 1 {
			return nil, &ringwire.RingError{Code: ringwire.CodeNotOwner, Message: "the topology moved"}
		}
		return appliedAll(ids), nil
	})
	all, ofA, _ := ownedKeys(scene, 3)
	result, err := queueUpserts(t, scene, all).Send(testContext(t))
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != "ok" {
		t.Fatalf("outcome %q, want ok after the resend", result.Outcome)
	}
	frames := log.framesAt("node-c")
	if len(frames) != 2 || frames[0].id != frames[1].id || !bytes.Equal(frames[0].payload, frames[1].payload) {
		t.Fatalf("node-c received %+v, want the identical frame twice (same id, same operations, same positions)", frames)
	}
	if a := log.framesAt("node-a"); len(a) != 1 || !slices.Equal(a[0].ids, ofA) {
		t.Fatalf("node-a received %+v, want its one frame, untouched by node-c's retry", a)
	}
	if log.total() != 3 {
		t.Fatalf("%d frames in all, want 3: no node but node-c saw a resend and nothing was regrouped", log.total())
	}
}

func TestBatchSplitSendAgainReusesEachFramesID(t *testing.T) {
	scene := newRouteScene(t)
	log := answerBatches(t, scene, okEverywhere)
	all, _, _ := ownedKeys(scene, 2)
	batch := queueUpserts(t, scene, all)
	for range 2 {
		if _, err := batch.Send(testContext(t)); err != nil {
			t.Fatal(err)
		}
	}
	for _, member := range []string{"node-a", "node-c"} {
		frames := log.framesAt(member)
		if len(frames) != 2 || frames[0].id != frames[1].id || !slices.Equal(frames[0].ids, frames[1].ids) {
			t.Fatalf("%s received %+v, want the same frame under the same id on both sends", member, frames)
		}
	}
}

func TestBatchSplitMovedHeaderResendsOnlyThatFrame(t *testing.T) {
	scene := newRouteScene(t)
	log := answerBatches(t, scene, func(member string, nth int, ids []string) ([]ringwire.RingAnswer, *ringwire.RingError) {
		answers := appliedAll(ids)
		if member == "node-c" && nth == 1 {
			answers[0] = ringwire.RingAnswer{Error: &ringwire.RingError{Code: ringwire.CodeSchemaNotCurrent, Message: "the schema moved"}}
		}
		return answers, nil
	})
	all, _, _ := ownedKeys(scene, 2)
	result, err := queueUpserts(t, scene, all).Send(testContext(t))
	if err != nil {
		t.Fatal(err)
	}
	if result.Outcome != "ok" || len(log.framesAt("node-a")) != 1 || len(log.framesAt("node-c")) != 2 {
		t.Fatalf("outcome %q, frames at a=%d c=%d, want ok, 1 and 2", result.Outcome, len(log.framesAt("node-a")), len(log.framesAt("node-c")))
	}
	if c := log.framesAt("node-c"); c[0].id != c[1].id {
		t.Fatalf("the header resend changed the request id: %x then %x", c[0].id, c[1].id)
	}
}

func TestBatchSplitPartialFailureNeverReportsAnUnknownWriteAsApplied(t *testing.T) {
	scene := newRouteScene(t)
	answerBatches(t, scene, func(member string, _ int, ids []string) ([]ringwire.RingAnswer, *ringwire.RingError) {
		if member == "node-c" {
			return nil, nil // the connection ends under the frame
		}
		return appliedAll(ids), nil
	})
	all, ofA, _ := ownedKeys(scene, 2)
	result, err := queueUpserts(t, scene, all).Send(testContext(t))
	if err == nil {
		t.Fatal("a frame whose connection ended was reported as sent")
	}
	if !IsUnknownOutcome(err) {
		t.Fatalf("IsUnknownOutcome(%v) = false, want true: node-c's frame was sent and its link ended", err)
	}
	if len(result.Answers) != len(all) || result.Outcome != "partial" {
		t.Fatalf("result %+v, want %d answers and outcome partial", result, len(all))
	}
	for position, id := range all {
		answer := result.Answers[position]
		if slices.Contains(ofA, id) {
			if answer.Err != nil || !answer.Write.Applied() {
				t.Fatalf("%s (node-a) answered %+v, want applied", id, answer)
			}
			continue
		}
		if answer.Write.Applied() || !IsUnknownOutcome(answer.Err) {
			t.Fatalf("%s (node-c) answered %+v, want an unknown-outcome error and no applied write", id, answer)
		}
	}
}

func TestBatchSplitRefusedFrameIsNotUnknown(t *testing.T) {
	scene := newRouteScene(t)
	answerBatches(t, scene, func(member string, _ int, ids []string) ([]ringwire.RingAnswer, *ringwire.RingError) {
		if member == "node-c" {
			return nil, &ringwire.RingError{Code: ringwire.CodeInvalidArgument, Message: "no"}
		}
		return appliedAll(ids), nil
	})
	all, ofA, _ := ownedKeys(scene, 2)
	result, err := queueUpserts(t, scene, all).Send(testContext(t))
	var refusal *Error
	if !errors.As(err, &refusal) || IsUnknownOutcome(err) {
		t.Fatalf("Send returned %v, want the server's refusal and not an unknown outcome", err)
	}
	for position, id := range all {
		failed := !slices.Contains(ofA, id)
		if failed != (result.Answers[position].Err != nil) {
			t.Fatalf("%s: answer %+v, failed=%v", id, result.Answers[position], failed)
		}
	}
}

func TestBatchWithNoViewIsOneFrameToTheDialledNode(t *testing.T) {
	var frames, ops int64
	var lock sync.Mutex
	var declared, seen atomic.Int64
	declared.Store(1)
	describe := describeHandler(t, &declared, &seen)
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		if frame.Op != hoarddbwire.OpRingBatch {
			describe(conn, frame)
			return
		}
		request, err := ringwire.DecodeRingBatch(frame.Payload)
		if err != nil {
			t.Error(err)
			return
		}
		lock.Lock()
		frames++
		ops += int64(len(request.Ops))
		lock.Unlock()
		payload, err := ringwire.EncodeRingReply(ringwire.RingReply{Outcome: "ok", Answers: appliedAll(make([]string, len(request.Ops)))})
		if err != nil {
			t.Error(err)
		}
		conn.reply(frame, payload)
	})
	client := dialWith(t, server.options())
	batch := client.NewBatch()
	bucket := client.Bucket("db", "User").In(batch)
	for _, id := range []string{"ada", "bob", "cy", "di"} {
		if _, err := bucket.Upsert(testContext(t), id, Doc{"Name": id}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := batch.Send(testContext(t)); err != nil {
		t.Fatal(err)
	}
	lock.Lock()
	defer lock.Unlock()
	if frames != 1 || ops != 4 {
		t.Fatalf("%d frames of %d operations, want one frame of 4: no view, so today's single frame", frames, ops)
	}
}

func TestBatchSplitSendsTheFramesInParallel(t *testing.T) {
	scene := newRouteScene(t)
	arrived := make(chan string, 2)
	release := make(chan struct{})
	var once sync.Once
	answerBatches(t, scene, func(member string, _ int, ids []string) ([]ringwire.RingAnswer, *ringwire.RingError) {
		arrived <- member
		if len(arrived) == 2 {
			once.Do(func() { close(release) })
		}
		select {
		case <-release:
		case <-time.After(5 * time.Second):
		}
		return appliedAll(ids), nil
	})
	all, _, _ := ownedKeys(scene, 2)
	began := time.Now()
	if _, err := queueUpserts(t, scene, all).Send(testContext(t)); err != nil {
		t.Fatal(err)
	}
	if time.Since(began) >= 5*time.Second {
		t.Fatal("the second frame was not sent until the first was answered: the frames go one after the other")
	}
}

func TestBatchSplitSendAgainAnswersEveryOperation(t *testing.T) {
	scene := newRouteScene(t)
	answerBatches(t, scene, okEverywhere)
	all, _, _ := ownedKeys(scene, 3)
	batch := queueUpserts(t, scene, all)
	if _, err := batch.Send(testContext(t)); err != nil {
		t.Fatal(err)
	}
	result, err := batch.Send(testContext(t))
	if err != nil || len(result.Answers) != len(all) {
		t.Fatalf("second send: %v, %d answers", err, len(result.Answers))
	}
}

// queueMore queues one upsert per id on batch, on the scene's bucket in app.
func queueMore(t *testing.T, scene *routeScene, batch *Batch, ids ...string) {
	t.Helper()
	bucket := scene.bucket("app").In(batch)
	for _, id := range ids {
		if _, err := bucket.Upsert(testContext(t), id, Doc{"Name": id}); err != nil {
			t.Fatalf("queuing %s: %v", id, err)
		}
	}
}

func TestBatchQueuedAfterASendKeepsTheOldFramesIDs(t *testing.T) {
	t.Run("an op for another owner leaves the first frame as it was", func(t *testing.T) {
		scene := newRouteScene(t)
		log := answerBatches(t, scene, okEverywhere)
		ofA, ofC := scene.keysOwnedBy("app", "node-a", 2), scene.keysOwnedBy("app", "node-c", 1)
		batch := queueUpserts(t, scene, ofA)
		if _, err := batch.Send(testContext(t)); err != nil {
			t.Fatal(err)
		}
		queueMore(t, scene, batch, ofC...)
		if _, err := batch.Send(testContext(t)); err != nil {
			t.Fatal(err)
		}
		frames := log.framesAt("node-a")
		if len(frames) != 2 || frames[0].id != frames[1].id || !slices.Equal(frames[1].ids, ofA) {
			t.Fatalf("node-a received %v, want its frame twice under one id with ops %v at the same indices", frames, ofA)
		}
		if c := log.framesAt("node-c"); len(c) != 1 || !slices.Equal(c[0].ids, ofC) || c[0].id == frames[0].id {
			t.Fatalf("node-c received %v, want one new frame of %v under a fresh id", c, ofC)
		}
	})
	t.Run("an op for the same owner joins its frame at the next index", func(t *testing.T) {
		scene := newRouteScene(t)
		log := answerBatches(t, scene, okEverywhere)
		ofA := scene.keysOwnedBy("app", "node-a", 3)
		batch := queueUpserts(t, scene, ofA[:2])
		if _, err := batch.Send(testContext(t)); err != nil {
			t.Fatal(err)
		}
		queueMore(t, scene, batch, ofA[2])
		if _, err := batch.Send(testContext(t)); err != nil {
			t.Fatal(err)
		}
		frames := log.framesAt("node-a")
		if len(frames) != 2 || frames[0].id != frames[1].id || !slices.Equal(frames[0].ids, ofA[:2]) || !slices.Equal(frames[1].ids, ofA) {
			t.Fatalf("node-a received %v, want one id, ops %v then %v", frames, ofA[:2], ofA)
		}
	})
	t.Run("a split batch keeps every frame's id", func(t *testing.T) {
		scene := newRouteScene(t)
		log := answerBatches(t, scene, okEverywhere)
		ofA, ofC := scene.keysOwnedBy("app", "node-a", 2), scene.keysOwnedBy("app", "node-c", 1)
		batch := queueUpserts(t, scene, []string{ofA[0], ofC[0]})
		if _, err := batch.Send(testContext(t)); err != nil {
			t.Fatal(err)
		}
		queueMore(t, scene, batch, ofA[1])
		if _, err := batch.Send(testContext(t)); err != nil {
			t.Fatal(err)
		}
		a, c := log.framesAt("node-a"), log.framesAt("node-c")
		if len(a) != 2 || a[0].id != a[1].id || !slices.Equal(a[1].ids, ofA) {
			t.Fatalf("node-a received %v, want one id and ops %v on the second send", a, ofA)
		}
		if len(c) != 2 || c[0].id != c[1].id || !slices.Equal(c[1].ids, ofC) {
			t.Fatalf("node-c received %v, want its frame again under the same id", c)
		}
	})
	t.Run("a pinned id refuses a batch that starts to split", func(t *testing.T) {
		scene := newRouteScene(t)
		log := answerBatches(t, scene, okEverywhere)
		ofA, ofC := scene.keysOwnedBy("app", "node-a", 1), scene.keysOwnedBy("app", "node-c", 1)
		pinned := [16]byte{7}
		batch := queueUpserts(t, scene, ofA)
		if _, err := batch.Send(testContext(t), WithRequestID(pinned)); err != nil {
			t.Fatal(err)
		}
		queueMore(t, scene, batch, ofC...)
		for _, options := range [][]CallOption{{WithRequestID(pinned)}, nil} {
			_, err := batch.Send(testContext(t), options...)
			if err == nil || !strings.Contains(err.Error(), "drop WithRequestID") {
				t.Fatalf("Send(%d options) returned %v, want the pinned-id refusal", len(options), err)
			}
		}
		if log.total() != 1 {
			t.Fatalf("%d frames in all, want only the first send's", log.total())
		}
	})
}

// TestBatchPlanAsksUsableOncePerMember: a member that stops being usable between two questions of
// one plan must not put two operations on one document in two frames.
func TestBatchPlanAsksUsableOncePerMember(t *testing.T) {
	scene := newRouteScene(t)
	id := scene.keysOwnedBy("app", "node-c", 1)[0]
	batch := queueUpserts(t, scene, []string{id, id})
	built, err := batch.buildAll(testContext(t))
	if err != nil {
		t.Fatal(err)
	}
	view := scene.client.routingView(testContext(t))
	asks := map[string]int{}
	flipping := func(member string) bool {
		asks[member]++
		return asks[member] == 1
	}
	frames := batch.planFramesFor(view, built, allPlaces(len(built)), flipping)
	if len(frames) != 1 || !slices.Equal(frames[0].ops, []int{0, 1}) {
		t.Fatalf("frames %+v, want one frame of both operations on the document", frames)
	}
}

// TestBatchFailedHeaderResendDoesNotDisownTheFirstExchange: the first exchange applied operation 0
// and refused operation 1 with SCHEMA_NOT_CURRENT; the resend is refused whole. Operation 0 was
// applied, so it must not be reported as refused.
func TestBatchFailedHeaderResendDoesNotDisownTheFirstExchange(t *testing.T) {
	scene := newRouteScene(t)
	answerBatches(t, scene, func(_ string, nth int, ids []string) ([]ringwire.RingAnswer, *ringwire.RingError) {
		if nth > 1 {
			return nil, &ringwire.RingError{Code: ringwire.CodeInvalidArgument, Message: "the resend is refused"}
		}
		answers := appliedAll(ids)
		answers[1] = ringwire.RingAnswer{Error: &ringwire.RingError{Code: ringwire.CodeSchemaNotCurrent, Message: "the schema moved"}}
		return answers, nil
	})
	result, err := queueUpserts(t, scene, scene.keysOwnedBy("app", "node-c", 2)).Send(testContext(t))
	if err == nil {
		t.Fatal("a refused resend was reported as success")
	}
	if len(result.Answers) != 2 {
		t.Fatalf("Send returned %d answers with %v, want both: operation 0 was applied by the first exchange", len(result.Answers), err)
	}
	if first := result.Answers[0]; first.Err != nil || !first.Write.Applied() {
		t.Fatalf("operation 0 answered %+v, want applied: the first exchange applied it", first)
	}
	var refusal *Error
	if !errors.As(result.Answers[1].Err, &refusal) || refusal.Code != ringwire.CodeInvalidArgument {
		t.Fatalf("operation 1 answered %v, want the resend's refusal", result.Answers[1].Err)
	}
}

func TestBatchOfMoreThan255OnOneOwnerIsCutInQueueOrder(t *testing.T) {
	scene := newRouteScene(t)
	log := answerBatches(t, scene, okEverywhere)
	ofC := scene.keysOwnedBy("app", "node-c", 600)
	result, err := queueUpserts(t, scene, ofC).Send(testContext(t))
	if err != nil || result.Outcome != "ok" || len(result.Answers) != 600 {
		t.Fatalf("Send: %v, %q, %d answers", err, result.Outcome, len(result.Answers))
	}
	frames := log.framesAt("node-c")
	if log.total() != 3 || len(frames) != 3 {
		t.Fatalf("%d frames in all, %d at node-c, want 3 at node-c", log.total(), len(frames))
	}
	slices.SortFunc(frames, func(a, b seenBatch) int { return len(b.ids) - len(a.ids) })
	byFirst := map[string]seenBatch{}
	for _, frame := range frames {
		byFirst[frame.ids[0]] = frame
	}
	for _, cut := range [][2]int{{0, 255}, {255, 510}, {510, 600}} {
		frame, ok := byFirst[ofC[cut[0]]]
		if !ok || !slices.Equal(frame.ids, ofC[cut[0]:cut[1]]) {
			t.Fatalf("no frame holds operations %d..%d in queue order; frames %v", cut[0], cut[1]-1, frames)
		}
	}
	if frames[0].id == frames[1].id || frames[1].id == frames[2].id || frames[0].id == frames[2].id {
		t.Fatalf("the three frames share a request id: %x %x %x", frames[0].id, frames[1].id, frames[2].id)
	}
}

func TestBatchOfMoreThan255AcrossOwnersCutsEachOwnersFrames(t *testing.T) {
	scene := newRouteScene(t)
	log := answerBatches(t, scene, func(_ string, _ int, ids []string) ([]ringwire.RingAnswer, *ringwire.RingError) {
		return echoRefusals(ids), nil
	})
	all, ofA, ofC := ownedKeys(scene, 300)
	result, err := queueUpserts(t, scene, all).Send(testContext(t))
	if err != nil || len(result.Answers) != 600 {
		t.Fatalf("Send: %v, %d answers", err, len(result.Answers))
	}
	for _, member := range []struct {
		name string
		own  []string
	}{{"node-a", ofA}, {"node-c", ofC}} {
		frames := log.framesAt(member.name)
		if len(frames) != 2 {
			t.Fatalf("%s received %d frames, want 2 (255 and 45)", member.name, len(frames))
		}
		slices.SortFunc(frames, func(a, b seenBatch) int { return len(b.ids) - len(a.ids) })
		if !slices.Equal(frames[0].ids, member.own[:255]) || !slices.Equal(frames[1].ids, member.own[255:]) || frames[0].id == frames[1].id {
			t.Fatalf("%s received %d and %d operations, want its keys 0..254 and 255..299 under two ids", member.name, len(frames[0].ids), len(frames[1].ids))
		}
	}
	for position, id := range all {
		var refusal *Error
		if !errors.As(result.Answers[position].Err, &refusal) || refusal.Message != id {
			t.Fatalf("answer %d is %v, want the answer of operation %d (%s)", position, result.Answers[position].Err, position, id)
		}
	}
}

func TestBatchQueuedAfterASendWithAFullFrameStartsAFrame(t *testing.T) {
	scene := newRouteScene(t)
	log := answerBatches(t, scene, okEverywhere)
	ofC := scene.keysOwnedBy("app", "node-c", 260)
	batch := queueUpserts(t, scene, ofC[:255])
	if _, err := batch.Send(testContext(t)); err != nil {
		t.Fatal(err)
	}
	queueMore(t, scene, batch, ofC[255:]...)
	if _, err := batch.Send(testContext(t)); err != nil {
		t.Fatal(err)
	}
	frames := log.framesAt("node-c")
	if len(frames) != 3 {
		t.Fatalf("%d frames, want the full frame twice and one new frame", len(frames))
	}
	var full, fresh []seenBatch
	for _, frame := range frames {
		if len(frame.ids) == 255 {
			full = append(full, frame)
		} else {
			fresh = append(fresh, frame)
		}
	}
	if len(full) != 2 || full[0].id != full[1].id || !slices.Equal(full[1].ids, ofC[:255]) || !bytes.Equal(full[0].payload, full[1].payload) {
		t.Fatalf("the full frame grew or changed id on the second send: %v", full)
	}
	if len(fresh) != 1 || fresh[0].id == full[0].id || !slices.Equal(fresh[0].ids, ofC[255:]) {
		t.Fatalf("the new operations went out as %v, want a new frame of %v under a fresh id", fresh, ofC[255:])
	}
}

func TestBatchQueuedAfterASendJoinsTheLastFrameWhileItHasRoom(t *testing.T) {
	scene := newRouteScene(t)
	log := answerBatches(t, scene, okEverywhere)
	ofC := scene.keysOwnedBy("app", "node-c", 320)
	batch := queueUpserts(t, scene, ofC[:300]) // 255 and 45
	if _, err := batch.Send(testContext(t)); err != nil {
		t.Fatal(err)
	}
	queueMore(t, scene, batch, ofC[300:]...) // 20 more: 45 -> 65
	if _, err := batch.Send(testContext(t)); err != nil {
		t.Fatal(err)
	}
	var small [][]string
	ids := map[[16]byte]bool{}
	for _, frame := range log.framesAt("node-c") {
		ids[frame.id] = true
		if len(frame.ids) > 255 {
			t.Fatalf("a frame of %d operations", len(frame.ids))
		}
		if frame.ids[0] == ofC[255] {
			small = append(small, frame.ids)
		}
	}
	if len(ids) != 2 || len(small) != 2 || !slices.Equal(small[0], ofC[255:300]) || !slices.Equal(small[1], ofC[255:]) {
		t.Fatalf("%d request ids, last frame sent as %d and %d operations, want 2 ids and 45 then 65 operations at the same places", len(ids), len(small[0]), len(small[len(small)-1]))
	}
}

func TestBatchOfMoreThan255RefusesAPinnedRequestIDBeforeSending(t *testing.T) {
	scene := newRouteScene(t)
	log := answerBatches(t, scene, okEverywhere)
	ofC := scene.keysOwnedBy("app", "node-c", 300)
	pinned := [16]byte{4, 2}
	_, err := queueUpserts(t, scene, ofC).Send(testContext(t), WithRequestID(pinned))
	if err == nil || !strings.Contains(err.Error(), "drop WithRequestID") || !strings.Contains(err.Error(), "2 frames") {
		t.Fatalf("Send returned %v, want the pinned-id refusal naming 2 frames and the fix", err)
	}
	if log.total() != 0 {
		t.Fatalf("%d frames were sent before the refusal", log.total())
	}
	// 255 operations are one frame: the pinned id is its id.
	if _, err := queueUpserts(t, scene, ofC[:255]).Send(testContext(t), WithRequestID(pinned)); err != nil {
		t.Fatal(err)
	}
	if frames := log.framesAt("node-c"); len(frames) != 1 || frames[0].id != pinned {
		t.Fatalf("frames %v, want one frame under the pinned id", frames)
	}
}

func TestBatchOfMoreThan255ResendsOneChunkIdentically(t *testing.T) {
	scene := newRouteScene(t)
	log := answerBatches(t, scene, func(_ string, _ int, ids []string) ([]ringwire.RingAnswer, *ringwire.RingError) {
		return appliedAll(ids), nil
	})
	refused := make(chan struct{})
	var once sync.Once
	for _, member := range scene.members {
		inner := member.onBatch
		member.onBatch = func(conn *fakeConn, frame hoarddbwire.Frame) bool {
			request, err := ringwire.DecodeRingBatch(frame.Payload)
			if err == nil && len(request.Ops) == 90 {
				first := false
				once.Do(func() { first = true; close(refused) })
				if first {
					conn.refuse(frame, ringwire.CodeNotOwner, "the topology moved")
					log.lock.Lock()
					log.frames = append(log.frames, seenBatch{member: "node-c", id: frame.ID, ids: idsFromOps(request), payload: slices.Clone(frame.Payload)})
					log.lock.Unlock()
					return true
				}
			}
			return inner(conn, frame)
		}
	}
	ofC := scene.keysOwnedBy("app", "node-c", 600)
	result, err := queueUpserts(t, scene, ofC).Send(testContext(t))
	if err != nil || result.Outcome != "ok" {
		t.Fatalf("Send: %v, %q", err, result.Outcome)
	}
	<-refused
	var sameChunk []seenBatch
	for _, frame := range log.framesAt("node-c") {
		if len(frame.ids) == 90 {
			sameChunk = append(sameChunk, frame)
		}
	}
	if len(sameChunk) != 2 || sameChunk[0].id != sameChunk[1].id || !bytes.Equal(sameChunk[0].payload, sameChunk[1].payload) {
		t.Fatalf("the 90-operation chunk was received as %v, want the identical frame twice", sameChunk)
	}
	if log.total() != 4 {
		t.Fatalf("%d frames in all, want 4: the two full chunks once and the refused one twice", log.total())
	}
}

// idsFromOps is the document ids of a decoded batch, in frame order.
func idsFromOps(request ringwire.RingBatchRequest) []string {
	ids := make([]string, len(request.Ops))
	for position, op := range request.Ops {
		ids[position] = decodeID(op.EncID)
	}
	return ids
}

// holdBatches makes every member answer each batch frame from its own goroutine once hold says
// so, so frames that share one connection are not handled one at a time. hold gets the number of
// the frame in arrival order and how many frames have arrived, and returns when the frame may be answered.
func holdBatches(t *testing.T, scene *routeScene, hold func(nth int, arrivals *atomic.Int64)) {
	t.Helper()
	var arrivals atomic.Int64
	for _, member := range scene.members {
		member.onBatch = func(conn *fakeConn, frame hoarddbwire.Frame) bool {
			request, err := ringwire.DecodeRingBatch(frame.Payload)
			if err != nil {
				t.Errorf("decoding a batch frame: %v", err)
				return true
			}
			nth := int(arrivals.Add(1))
			// The goroutine ends when hold returns; a test that holds forever releases it before it ends.
			go func() {
				hold(nth, &arrivals)
				payload, err := ringwire.EncodeRingReply(ringwire.RingReply{Outcome: "ok", Answers: appliedAll(make([]string, len(request.Ops)))})
				if err != nil {
					t.Errorf("encoding a batch reply: %v", err)
				}
				conn.reply(frame, payload)
			}()
			return true
		}
	}
}

// TestBatchChunksRunInParallelWhenNoDocumentIsInTwo: frames of one owner that share no document
// are in flight together.
func TestBatchChunksRunInParallelWhenNoDocumentIsInTwo(t *testing.T) {
	scene := newRouteScene(t)
	both := make(chan struct{})
	var once sync.Once
	var arrived atomic.Int64
	holdBatches(t, scene, func(int, *atomic.Int64) {
		if arrived.Add(1) == 2 {
			once.Do(func() { close(both) })
		}
		select {
		case <-both:
		case <-time.After(5 * time.Second):
		}
	})
	ofC := scene.keysOwnedBy("app", "node-c", 300)
	began := time.Now()
	if _, err := queueUpserts(t, scene, ofC).Send(testContext(t)); err != nil {
		t.Fatal(err)
	}
	if time.Since(began) >= 5*time.Second {
		t.Fatal("the second chunk was not sent until the first was answered")
	}
}

// TestBatchChunksKeepOneDocumentsOperationsInOrder: operations on one document apply in queue
// order, so a chunk that holds a document an earlier chunk of the batch holds waits for it.
func TestBatchChunksKeepOneDocumentsOperationsInOrder(t *testing.T) {
	scene := newRouteScene(t)
	var arrivedWhenAnswered atomic.Int64
	holdBatches(t, scene, func(nth int, arrivals *atomic.Int64) {
		if nth == 1 {
			time.Sleep(300 * time.Millisecond)
			arrivedWhenAnswered.Store(arrivals.Load())
		}
	})
	ofC := scene.keysOwnedBy("app", "node-c", 300)
	ids := append(slices.Clone(ofC), ofC[0]) // the first document is written again in the second chunk
	if _, err := queueUpserts(t, scene, ids).Send(testContext(t)); err != nil {
		t.Fatal(err)
	}
	if got := arrivedWhenAnswered.Load(); got != 1 {
		t.Fatalf("%d frames had arrived when the first was answered, want 1: the second chunk writes a document the first also writes and must wait for it", got)
	}
}

// TestBatchChunksEndWhenTheCallIsCancelled: a frame that waits for an earlier one, and the one it
// waits for, both end when the context ends, and Send returns every answer with the failure.
func TestBatchChunksEndWhenTheCallIsCancelled(t *testing.T) {
	scene := newRouteScene(t)
	stuck := make(chan struct{})
	holdBatches(t, scene, func(int, *atomic.Int64) { <-stuck })
	defer close(stuck)
	ofC := scene.keysOwnedBy("app", "node-c", 300)
	ids := append(slices.Clone(ofC), ofC[0])
	ctx, cancel := context.WithTimeout(testContext(t), 300*time.Millisecond)
	defer cancel()
	result, err := queueUpserts(t, scene, ids).Send(ctx)
	if err == nil || len(result.Answers) != len(ids) {
		t.Fatalf("Send returned %v with %d answers, want the failure and %d answers", err, len(result.Answers), len(ids))
	}
	for position, answer := range result.Answers {
		if answer.Err == nil || answer.Write.Applied() {
			t.Fatalf("answer %d is %+v, want the failure and no applied write", position, answer)
		}
	}
}

func TestBatchOfMoreThan255WithNoViewGoesToTheDialledNodeInFrames(t *testing.T) {
	var lock sync.Mutex
	var sizes []int
	var declared, seen atomic.Int64
	declared.Store(1)
	describe := describeHandler(t, &declared, &seen)
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		if frame.Op != hoarddbwire.OpRingBatch {
			describe(conn, frame)
			return
		}
		request, err := ringwire.DecodeRingBatch(frame.Payload)
		if err != nil {
			t.Error(err)
			return
		}
		lock.Lock()
		sizes = append(sizes, len(request.Ops))
		lock.Unlock()
		payload, err := ringwire.EncodeRingReply(ringwire.RingReply{Outcome: "ok", Answers: appliedAll(make([]string, len(request.Ops)))})
		if err != nil {
			t.Error(err)
		}
		conn.reply(frame, payload)
	})
	client := dialWith(t, server.options())
	batch := client.NewBatch()
	bucket := client.Bucket("db", "User").In(batch)
	for position := range 520 {
		if _, err := bucket.Upsert(testContext(t), fmt.Sprintf("u%d", position), Doc{"Name": "x"}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := batch.Send(testContext(t)); err != nil {
		t.Fatal(err)
	}
	lock.Lock()
	defer lock.Unlock()
	slices.Sort(sizes)
	if !slices.Equal(sizes, []int{10, 255, 255}) {
		t.Fatalf("frames of %v operations, want 10, 255 and 255", sizes)
	}
}

// threeFramesOnOneDocument is 600 keys of node-c with the first key written again in the second and
// third frame, so the frames hold 255, 255 and 90 operations and all of them hold one document.
func threeFramesOnOneDocument(scene *routeScene) []string {
	ids := scene.keysOwnedBy("app", "node-c", 600)
	ids[255], ids[510] = ids[0], ids[0]
	return ids
}

// TestBatchHoldsLaterFramesOfADocumentWhenAnEarlierOneFailed: frame 1's connection ends, so it may
// or may not be applied. Frames 2 and 3 write the same document, and sending them would apply them
// before frame 1 on a Send again, so they are held back, unsent and not unknown. A Send again sends
// the three in order under the ids they were planned with.
func TestBatchHoldsLaterFramesOfADocumentWhenAnEarlierOneFailed(t *testing.T) {
	scene := newRouteScene(t)
	ids := threeFramesOnOneDocument(scene)
	var dropped atomic.Bool
	log := answerBatches(t, scene, func(_ string, _ int, got []string) ([]ringwire.RingAnswer, *ringwire.RingError) {
		if got[1] == ids[1] && dropped.CompareAndSwap(false, true) {
			return nil, nil // the connection ends under the first frame
		}
		return appliedAll(got), nil
	})
	batch := queueUpserts(t, scene, ids)
	result, err := batch.Send(testContext(t))
	if err == nil || len(result.Answers) != len(ids) || result.Outcome != "partial" {
		t.Fatalf("Send returned %v, %q, %d answers; want a failure, partial and %d answers", err, result.Outcome, len(result.Answers), len(ids))
	}
	if log.total() != 1 {
		t.Fatalf("%d frames were sent, want only the first: the other two hold its document", log.total())
	}
	for position, answer := range result.Answers {
		switch {
		case position < 255:
			if !IsUnknownOutcome(answer.Err) {
				t.Fatalf("answer %d is %+v, want an unknown outcome: its frame's connection ended", position, answer)
			}
		case answer.Err == nil || IsUnknownOutcome(answer.Err) || answer.Write.Applied():
			t.Fatalf("answer %d is %+v, want a not-sent failure that is neither unknown nor applied", position, answer)
		}
	}
	if !strings.Contains(result.Answers[300].Err.Error(), "Send again to retry them in order") {
		t.Fatalf("the held-back answer reads %q, want it to say what to do", result.Answers[300].Err)
	}
	if !strings.Contains(err.Error(), "3 of the 3 frames") {
		t.Fatalf("Send's error is %q, want it to count the held-back frames", err)
	}
	again, err := batch.Send(testContext(t))
	if err != nil || again.Outcome != "ok" {
		t.Fatalf("Send again: %v, %q", err, again.Outcome)
	}
	frames := log.framesAt("node-c")
	if len(frames) != 4 {
		t.Fatalf("%d frames in all, want the dropped one twice and the others once", len(frames))
	}
	for position, size := range []int{255, 255, 255, 90} {
		if len(frames[position].ids) != size {
			t.Fatalf("frame %d of the sends carries %d operations, want %d: frames must go in queue order", position, len(frames[position].ids), size)
		}
	}
	if frames[0].id != frames[1].id || frames[1].id == frames[2].id || frames[2].id == frames[3].id {
		t.Fatalf("request ids %x %x %x %x: the first frame must keep its id and the others have their own", frames[0].id[:2], frames[1].id[:2], frames[2].id[:2], frames[3].id[:2])
	}
}

// TestBatchHoldsFramesAfterARefusedFrame: a frame the server refuses whole was not applied, but the
// frames after it on its document are still held, so the caller retries them in order.
func TestBatchHoldsFramesAfterARefusedFrame(t *testing.T) {
	scene := newRouteScene(t)
	ids := threeFramesOnOneDocument(scene)
	log := answerBatches(t, scene, func(_ string, _ int, got []string) ([]ringwire.RingAnswer, *ringwire.RingError) {
		if got[1] == ids[1] {
			return nil, &ringwire.RingError{Code: ringwire.CodeInvalidArgument, Message: "no"}
		}
		return appliedAll(got), nil
	})
	result, err := queueUpserts(t, scene, ids).Send(testContext(t))
	if err == nil || log.total() != 1 {
		t.Fatalf("Send returned %v after %d frames, want a failure after 1", err, log.total())
	}
	for _, position := range []int{255, 509, 510, 599} {
		if answer := result.Answers[position]; answer.Err == nil || IsUnknownOutcome(answer.Err) || answer.Write.Applied() {
			t.Fatalf("answer %d is %+v, want a not-sent failure", position, answer)
		}
	}
}

// TestBatchOnOneDocumentRunsInOrderAtTheBound: 40 frames that all hold one document, with the
// in-flight bound at 16, go out one at a time in queue order and none waits forever.
func TestBatchOnOneDocumentRunsInOrderAtTheBound(t *testing.T) {
	scene := newRouteScene(t)
	log := answerBatches(t, scene, okEverywhere)
	ids := scene.keysOwnedBy("app", "node-c", 40*255)
	for frame := 1; frame < 40; frame++ {
		ids[frame*255] = ids[0]
	}
	result, err := queueUpserts(t, scene, ids).Send(testContext(t))
	if err != nil || result.Outcome != "ok" || len(result.Answers) != len(ids) {
		t.Fatalf("Send: %v, %q, %d answers", err, result.Outcome, len(result.Answers))
	}
	frames := log.framesAt("node-c")
	if len(frames) != 40 {
		t.Fatalf("%d frames, want 40", len(frames))
	}
	for position, frame := range frames {
		if want := ids[position*255+1]; frame.ids[1] != want {
			t.Fatalf("frame %d arrived with %s second, want %s: the frames of one document go in queue order", position, frame.ids[1], want)
		}
	}
}

// TestBatchExtendNeverPutsAnOperationBeforeAnOlderOneOfItsDocument: the owner of a document changed
// between two Sends, so its older operation is in a later frame on another node. A new operation
// for it must not join an earlier frame, which would apply it first; it gets a frame of its own,
// which the frames are then ordered after.
func TestBatchExtendNeverPutsAnOperationBeforeAnOlderOneOfItsDocument(t *testing.T) {
	scene := newRouteScene(t)
	ofC := scene.keysOwnedBy("app", "node-c", 2)
	// Operations 0, 1, 2: a document, the document again, the document again. The plan so far
	// holds 0 in a frame on the dialled node and 1 in a later frame on another node; the dialled
	// node is where a new operation goes when the view gives no better owner.
	batch := queueUpserts(t, scene, []string{ofC[0], ofC[1], ofC[1]})
	built, err := batch.buildAll(testContext(t))
	if err != nil {
		t.Fatal(err)
	}
	elsewhere := &memberPool{}
	held := []batchFrame{
		{pool: scene.client.home, ops: []int{0}, id: [16]byte{1}},
		{pool: elsewhere, ops: []int{1}, id: [16]byte{2}},
	}
	batch.planned = 2
	frames := batch.extendFrames(nil, held, built, func(string) bool { return true })
	if len(frames) != 3 || !slices.Equal(frames[0].ops, []int{0}) || !slices.Equal(frames[1].ops, []int{1}) || !slices.Equal(frames[2].ops, []int{2}) {
		t.Fatalf("frames %+v, want the new operation in a frame of its own after the one that holds its document", frames)
	}
	if frames[2].pool != scene.client.home || frames[2].id == frames[0].id || frames[2].id == frames[1].id {
		t.Fatalf("the new frame is %+v, want the dialled node and a fresh id", frames[2])
	}
	waits := (&Batch{client: batch.client, ops: batch.ops, frames: frames}).frameOrder()
	if !slices.Equal(waits[2], []int{1}) {
		t.Fatalf("the new frame waits for %v, want frame 1", waits[2])
	}
	// An operation on a document no later frame holds still joins the owner's last frame.
	other := queueUpserts(t, scene, []string{ofC[0], ofC[1], ofC[0]})
	built, err = other.buildAll(testContext(t))
	if err != nil {
		t.Fatal(err)
	}
	other.planned = 2
	joined := other.extendFrames(nil, held, built, func(string) bool { return true })
	if len(joined) != 2 || !slices.Equal(joined[0].ops, []int{0, 2}) {
		t.Fatalf("frames %+v, want operation 2 to join frame 0: no later frame holds its document", joined)
	}
}

// TestBatchRefusesAnotherRequestIDAfterItWasSent: a resend must go out under the id of the first
// send, or the server cannot de-duplicate it. A different WithRequestID on a Batch already sent is
// refused, before anything is sent, with the fix.
func TestBatchRefusesAnotherRequestIDAfterItWasSent(t *testing.T) {
	scene := newRouteScene(t)
	log := answerBatches(t, scene, okEverywhere)
	ofC := scene.keysOwnedBy("app", "node-c", 2)
	first, other := [16]byte{5}, [16]byte{6}
	batch := queueUpserts(t, scene, ofC)
	if _, err := batch.Send(testContext(t), WithRequestID(first)); err != nil {
		t.Fatal(err)
	}
	_, err := batch.Send(testContext(t), WithRequestID(other))
	if err == nil || !strings.Contains(err.Error(), "start a new Batch") {
		t.Fatalf("Send with another id returned %v, want a refusal that says to start a new Batch", err)
	}
	if log.total() != 1 {
		t.Fatalf("%d frames were sent, want only the first send's", log.total())
	}
	// The same id, or none, is the retry the Batch promises.
	for _, options := range [][]CallOption{{WithRequestID(first)}, nil} {
		if _, err := batch.Send(testContext(t), options...); err != nil {
			t.Fatal(err)
		}
	}
	for _, frame := range log.framesAt("node-c") {
		if frame.id != first {
			t.Fatalf("a frame went out under %x, want %x every time", frame.id, first)
		}
	}
	// An id the driver drew is just as fixed as a pinned one.
	drawn := queueUpserts(t, scene, ofC)
	if _, err := drawn.Send(testContext(t)); err != nil {
		t.Fatal(err)
	}
	if _, err := drawn.Send(testContext(t), WithRequestID(other)); err == nil {
		t.Fatal("an id was pinned on a Batch that had been sent under another")
	}
}

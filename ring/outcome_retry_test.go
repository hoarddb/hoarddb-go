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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// The word a ring error frame carries in write_outcome describes the frame it came on, one
// attempt. These tests build the frames as raw BSON, so they do not depend on the codec's field.
//
// A script entry is one answer of the fake owner: "ok" is a success, "" is an UNAVAILABLE with
// no member (an older node), and "not_applied", "applied" and "unknown" are an UNAVAILABLE that
// carries that word. After the script every frame is answered "ok".

// unavailablePayload is the payload of an UNAVAILABLE error frame with the member word, or none.
func unavailablePayload(t *testing.T, word string) []byte {
	t.Helper()
	code := ringwire.CodeUnavailable
	switch word {
	case "schema":
		code, word = ringwire.CodeSchemaNotCurrent, ""
	case "noquorum":
		code, word = ringwire.CodeNoQuorum, ""
	case "stopping":
		code, word = ringwire.CodeStopping, ""
	case "conflict":
		code, word = ringwire.CodeConflict, ""
	case "bucketexists":
		code, word = ringwire.CodeBucketExists, ""
	case "noquorum+member":
		code, word = ringwire.CodeNoQuorum, "applied"
	}
	doc := bson.D{{Key: "code", Value: int32(code)}, {Key: "message", Value: "the scene refuses this request for now"}}
	if word != "" {
		doc = append(doc, bson.E{Key: "write_outcome", Value: word})
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// scriptKeyed makes memberID answer its lone keyed frames as script says.
func (s *routeScene) scriptKeyed(memberID string, script ...string) {
	s.t.Helper()
	found := true
	document, err := bson.Marshal(bson.D{{Key: "_id_", Value: "answered"}})
	if err != nil {
		s.t.Fatal(err)
	}
	success, err := ringwire.EncodeRingReply(ringwire.RingReply{WriteOutcome: "applied", Found: &found, Elements: [][]byte{document}})
	if err != nil {
		s.t.Fatal(err)
	}
	var lock sync.Mutex
	seen := 0
	s.members[memberID].setOnKeyed(func(conn *fakeConn, frame hoarddbwire.Frame) bool {
		lock.Lock()
		at := seen
		seen++
		lock.Unlock()
		if at >= len(script) || script[at] == "ok" {
			conn.reply(frame, success)
			return true
		}
		conn.send(hoarddbwire.Frame{Op: hoarddbwire.OpError, ID: frame.ID, Payload: unavailablePayload(s.t, script[at])})
		return true
	})
}

// outcomeWrites are the writes of the retry table: one that applies to the same effect when sent
// twice, and the four kinds that apply again.
var outcomeWrites = []struct {
	name        string
	idempotent  bool
	callAtOwner func(ctx context.Context, scene *routeScene, id string, options ...CallOption) error
}{
	{"insert", true, func(ctx context.Context, scene *routeScene, id string, options ...CallOption) error {
		_, err := scene.bucket("app").Insert(ctx, id, Doc{"Name": "Ada"}, options...)
		return err
	}},
	{"push", false, func(ctx context.Context, scene *routeScene, id string, options ...CallOption) error {
		_, err := scene.bucket("app").Push(ctx, id, "Purchases", Doc{"title": "book"}, options...)
		return err
	}},
	{"pop", false, func(ctx context.Context, scene *routeScene, id string, options ...CallOption) error {
		_, err := scene.bucket("app").Pop(ctx, id, "Purchases", options...)
		return err
	}},
	{"take", false, func(ctx context.Context, scene *routeScene, id string, options ...CallOption) error {
		_, err := scene.bucket("app").Take(ctx, id, "Purchases", "book", options...)
		return err
	}},
	{"increment", false, func(ctx context.Context, scene *routeScene, id string, options ...CallOption) error {
		_, err := scene.bucket("app").Inc(ctx, id, "Purchases", "book", map[string]any{"n": int64(1)}, options...)
		return err
	}},
}

// TestUnavailableNotAppliedIsResentForAnyWrite: a frame that says nothing was written is safe to
// send again for every write, a push, a pop, a take and an increment included, under the call's
// one request id, until the answer is a success.
func TestUnavailableNotAppliedIsResentForAnyWrite(t *testing.T) {
	for _, write := range outcomeWrites {
		t.Run(write.name, func(t *testing.T) {
			scene := newRouteScene(t)
			scene.client.retryWait = func(int) time.Duration { return 0 }
			scene.scriptKeyed("node-c", "not_applied", "not_applied")
			id := scene.keysOwnedBy("app", "node-c", 1)[0]
			requestID := scene.client.NextRequestID()
			if err := write.callAtOwner(testContext(t), scene, id, WithRequestID(requestID)); err != nil {
				t.Fatalf("refused twice with not_applied and then answered, the %s returned %v, want success", write.name, err)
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
	t.Run("NoResend stops it", func(t *testing.T) {
		scene := newRouteScene(t)
		scene.client.retryWait = func(int) time.Duration { return 0 }
		scene.client.opts.NoResend = true
		scene.scriptKeyed("node-c", "not_applied")
		id := scene.keysOwnedBy("app", "node-c", 1)[0]
		_, err := scene.bucket("app").Push(testContext(t), id, "Purchases", Doc{"title": "book"})
		wantRefusal(t, err, ringwire.CodeUnavailable)
		if got := len(scene.keyedIDs("node-c")); got != 1 {
			t.Fatalf("the owner received %d frames, want 1: NoResend means one frame per request", got)
		}
	})
}

// TestUnavailableAppliedIsNeverResentAndExposesTheOutcome: a frame that says the write took its
// position is not sent again for a write that would apply twice, and the caller gets the
// server's refusal, not an unknown outcome.
func TestUnavailableAppliedIsNeverResentAndExposesTheOutcome(t *testing.T) {
	for _, write := range outcomeWrites {
		if write.idempotent {
			continue
		}
		t.Run(write.name, func(t *testing.T) {
			scene := newRouteScene(t)
			scene.client.retryWait = func(int) time.Duration { return 0 }
			scene.scriptKeyed("node-c", "applied")
			id := scene.keysOwnedBy("app", "node-c", 1)[0]
			err := write.callAtOwner(testContext(t), scene, id)
			wantRefusal(t, err, ringwire.CodeUnavailable)
			if IsUnknownOutcome(err) {
				t.Fatalf("IsUnknownOutcome(%v) = true, want false: the server said the write applied", err)
			}
			if got := len(scene.keyedIDs("node-c")); got != 1 {
				t.Fatalf("the owner received %d frames, want 1: an applied write that would apply twice is never resent", got)
			}
		})
	}
	t.Run("an idempotent write is resent as before", func(t *testing.T) {
		scene := newRouteScene(t)
		scene.client.retryWait = func(int) time.Duration { return 0 }
		scene.scriptKeyed("node-c", "applied")
		id := scene.keysOwnedBy("app", "node-c", 1)[0]
		if err := outcomeWrites[0].callAtOwner(testContext(t), scene, id); err != nil {
			t.Fatalf("the insert returned %v, want success: the owner answers a same-id resend from its dedupe entry", err)
		}
		if got := len(scene.keyedIDs("node-c")); got != 2 {
			t.Fatalf("the owner received %d frames, want 2", got)
		}
	})
	t.Run("an idempotent write that stays applied ends as the refusal, not as unknown", func(t *testing.T) {
		scene := newRouteScene(t)
		scene.client.retryWait = resendAtOnceThenWait
		scene.scriptKeyed("node-c", "applied", "applied", "applied", "applied")
		_, err := persistentInsert(t, scene, 150*time.Millisecond)
		wantRefusal(t, err, ringwire.CodeUnavailable)
		if IsUnknownOutcome(err) {
			t.Fatalf("IsUnknownOutcome(%v) = true, want false: every answer said applied", err)
		}
	})
}

// TestUnavailableUnknownAndUnstatedKeepTheInterimRule: the word unknown, and no word at all (an
// older node), read as before: a write that applies again is declared unknown at once, and a
// write that applies to the same effect is sent again.
func TestUnavailableUnknownAndUnstatedKeepTheInterimRule(t *testing.T) {
	for _, word := range []string{"unknown", ""} {
		name := word
		if name == "" {
			name = "no member"
		}
		for _, write := range outcomeWrites {
			t.Run(name+"/"+write.name, func(t *testing.T) {
				scene := newRouteScene(t)
				scene.client.retryWait = func(int) time.Duration { return 0 }
				scene.scriptKeyed("node-c", word)
				id := scene.keysOwnedBy("app", "node-c", 1)[0]
				err := write.callAtOwner(testContext(t), scene, id)
				frames := len(scene.keyedIDs("node-c"))
				if write.idempotent {
					if err != nil || frames != 2 {
						t.Fatalf("the insert returned %v after %d frames, want success after 2", err, frames)
					}
					return
				}
				wantRefusal(t, err, ringwire.CodeUnavailable)
				if !IsUnknownOutcome(err) {
					t.Fatalf("IsUnknownOutcome(%v) = false, want true", err)
				}
				if frames != 1 {
					t.Fatalf("the owner received %d frames, want 1", frames)
				}
			})
		}
	}
}

// batchAnswer is what the fake owner answers one operation of a batch frame.
type batchAnswer struct {
	word    string // "" is an UNAVAILABLE with no member; "schema" is SCHEMA_NOT_CURRENT; ignored when reply is set
	frame   bool   // the first answer of an attempt only: refuse the whole frame with word
	reply   *ringwire.RingReply
	isError bool
}

func answerWord(word string) batchAnswer { return batchAnswer{word: word, isError: true} }

func answerReply(reply ringwire.RingReply) batchAnswer { return batchAnswer{reply: &reply} }

// batchReplyPayload is the RING_REPLY of a batch with the answers given, built as raw BSON.
func batchReplyPayload(t *testing.T, answers []batchAnswer) []byte {
	t.Helper()
	outcome := ringwire.BatchOK
	wire := make(bson.A, 0, len(answers))
	for _, answer := range answers {
		if answer.isError {
			outcome = ringwire.BatchPartial
			wire = append(wire, bson.D{{Key: "error", Value: unavailablePayload(t, answer.word)}})
			continue
		}
		raw, err := ringwire.EncodeRingReply(*answer.reply)
		if err != nil {
			t.Fatal(err)
		}
		wire = append(wire, bson.D{{Key: "reply", Value: raw}})
	}
	payload, err := bson.Marshal(bson.D{{Key: "outcome", Value: outcome}, {Key: "answers", Value: wire}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ringwire.DecodeRingReply(payload); err != nil {
		t.Fatalf("the test's batch reply does not decode: %v", err)
	}
	return payload
}

// scriptBatch makes every member answer its batch frames with the attempts given, one slice of
// answers per frame received; after them it answers every operation with a plain success. It
// returns the request ids of the frames it received.
func (s *routeScene) scriptBatch(attempts ...[]batchAnswer) func() [][16]byte {
	s.t.Helper()
	var lock sync.Mutex
	var ids [][16]byte
	for _, member := range s.members {
		member.onBatch = func(conn *fakeConn, frame hoarddbwire.Frame) bool {
			lock.Lock()
			at := len(ids)
			ids = append(ids, frame.ID)
			lock.Unlock()
			if at < len(attempts) {
				switch {
				case len(attempts[at]) == 0: // end the connection under the frame
					_ = conn.raw.Close()
				case attempts[at][0].frame:
					conn.send(hoarddbwire.Frame{Op: hoarddbwire.OpError, ID: frame.ID, Payload: unavailablePayload(s.t, attempts[at][0].word)})
				default:
					conn.reply(frame, batchReplyPayload(s.t, attempts[at]))
				}
				return true
			}
			request, err := ringwire.DecodeRingBatch(frame.Payload)
			if err != nil {
				s.t.Errorf("the batch frame does not decode: %v", err)
				return true
			}
			plain := make([]batchAnswer, len(request.Ops))
			for position := range plain {
				plain[position] = answerReply(ringwire.RingReply{WriteOutcome: "applied"})
			}
			conn.reply(frame, batchReplyPayload(s.t, plain))
			return true
		}
	}
	return func() [][16]byte {
		lock.Lock()
		defer lock.Unlock()
		return append([][16]byte(nil), ids...)
	}
}

// batchOfThree queues an insert, a pop and an insert, all on node-c.
func batchOfThree(t *testing.T, scene *routeScene) *Batch {
	t.Helper()
	batch := scene.client.NewBatch()
	bucket := scene.bucket("app").In(batch)
	ids := scene.keysOwnedBy("app", "node-c", 3)
	ctx := testContext(t)
	if _, err := bucket.Insert(ctx, ids[0], Doc{"Name": "Ada"}); err != nil {
		t.Fatal(err)
	}
	if _, err := bucket.Pop(ctx, ids[1], "Purchases"); err != nil {
		t.Fatal(err)
	}
	if _, err := bucket.Insert(ctx, ids[2], Doc{"Name": "Bo"}); err != nil {
		t.Fatal(err)
	}
	return batch
}

// TestABatchIsResentWhenEveryRefusalIsNotApplied: a frame whose every UNAVAILABLE answer says
// not_applied is sent again whole, under its request id. The operations that applied the first
// time answer from the owner's dedupe entry, and the driver shows what the entry holds. A frame
// with any other UNAVAILABLE answer is sent once, as before.
func TestABatchIsResentWhenEveryRefusalIsNotApplied(t *testing.T) {
	applied := ringwire.RingReply{WriteOutcome: "applied"}
	t.Run("every refusal not_applied: the frame is sent again under its id", func(t *testing.T) {
		scene := newRouteScene(t)
		scene.client.retryWait = func(int) time.Duration { return 0 }
		sent := scene.scriptBatch([]batchAnswer{answerReply(applied), answerWord("not_applied"), answerWord("not_applied")})
		result, err := batchOfThree(t, scene).Send(testContext(t))
		if err != nil {
			t.Fatalf("Send returned %v, want success after the resend", err)
		}
		if result.Outcome != "ok" {
			t.Fatalf("the outcome is %q, want ok", result.Outcome)
		}
		for position, answer := range result.Answers {
			if answer.Err != nil {
				t.Fatalf("operation %d carries %v, want an answer", position, answer.Err)
			}
		}
		ids := sent()
		if len(ids) != 2 || ids[0] != ids[1] {
			t.Fatalf("the owner received the frame ids %x, want one id twice", ids)
		}
	})
	t.Run("an applied irreversible sibling answers deduped with its stored result", func(t *testing.T) {
		scene := newRouteScene(t)
		scene.client.retryWait = func(int) time.Duration { return 0 }
		found := true
		popped, err := bson.Marshal(bson.D{{Key: "title", Value: "book"}})
		if err != nil {
			t.Fatal(err)
		}
		first := ringwire.RingReply{WriteOutcome: "applied", Found: &found, Elements: [][]byte{popped}}
		again := ringwire.RingReply{WriteOutcome: "applied", Found: &found, Elements: [][]byte{popped}, Deduped: true}
		scene.scriptBatch(
			[]batchAnswer{answerReply(applied), answerReply(first), answerWord("not_applied")},
			[]batchAnswer{answerReply(ringwire.RingReply{WriteOutcome: "applied", Deduped: true}), answerReply(again), answerReply(applied)},
		)
		result, err := batchOfThree(t, scene).Send(testContext(t))
		if err != nil {
			t.Fatalf("Send returned %v, want success after the resend", err)
		}
		pop := result.Answers[1]
		if !pop.Write.Deduped || !pop.Found || len(pop.Elements) != 1 {
			t.Fatalf("the pop answered Deduped=%v Found=%v with %d elements, want the stored result from the dedupe entry", pop.Write.Deduped, pop.Found, len(pop.Elements))
		}
	})
	t.Run("a sibling whose result was too large to store surfaces as truncated", func(t *testing.T) {
		scene := newRouteScene(t)
		scene.client.retryWait = func(int) time.Duration { return 0 }
		scene.scriptBatch(
			[]batchAnswer{answerReply(applied), answerReply(applied), answerWord("not_applied")},
			[]batchAnswer{
				answerReply(ringwire.RingReply{WriteOutcome: "applied", Deduped: true, DocumentTruncated: true}),
				answerReply(ringwire.RingReply{WriteOutcome: "applied", Deduped: true}), answerReply(applied),
			},
		)
		result, err := batchOfThree(t, scene).Send(testContext(t))
		if err != nil {
			t.Fatalf("Send returned %v, want success after the resend", err)
		}
		if !result.Answers[0].Write.DocumentTruncated {
			t.Fatal("the first operation's answer does not say its result was truncated; the caller must be told to read the document")
		}
	})
	for _, other := range []struct {
		name  string
		words []batchAnswer
	}{
		{"one unknown", []batchAnswer{answerReply(applied), answerWord("not_applied"), answerWord("unknown")}},
		{"one applied", []batchAnswer{answerReply(applied), answerWord("not_applied"), answerWord("applied")}},
		{"one with no member", []batchAnswer{answerReply(applied), answerWord("not_applied"), answerWord("")}},
	} {
		t.Run(other.name+": the frame is sent once", func(t *testing.T) {
			scene := newRouteScene(t)
			scene.client.retryWait = func(int) time.Duration { return 0 }
			sent := scene.scriptBatch(other.words)
			result, err := batchOfThree(t, scene).Send(testContext(t))
			if err != nil {
				t.Fatalf("Send returned %v, want the per-operation answers", err)
			}
			if got := len(sent()); got != 1 {
				t.Fatalf("the owner received %d frames, want 1", got)
			}
			wantRefusal(t, result.Answers[1].Err, ringwire.CodeUnavailable)
		})
	}
}

// scriptKeyedForever makes memberID answer every lone keyed frame UNAVAILABLE with word.
func (s *routeScene) scriptKeyedForever(memberID, word string) {
	s.t.Helper()
	script := make([]string, 1000)
	for at := range script {
		script[at] = word
	}
	s.scriptKeyed(memberID, script...)
}

// TestWriteOutcomeOfReadsTheWordTheDriverHolds: a refusal that carries the member, and a write the
// driver declared unknown, are stated; everything else is not, and false is never "not applied".
func TestWriteOutcomeOfReadsTheWordTheDriverHolds(t *testing.T) {
	declared := unknownWriteError(errors.New("connection lost"), [16]byte{1})
	for _, c := range []struct {
		name   string
		err    error
		want   ringwire.WriteOutcome
		stated bool
	}{
		{"nil", nil, "", false},
		{"a plain error", errors.New("boom"), "", false},
		{"a refusal with no word", &Error{Code: ringwire.CodeUnavailable, Message: "x"}, "", false},
		{"not_applied", &Error{Code: ringwire.CodeUnavailable, Message: "x", Outcome: ringwire.WriteNotApplied}, ringwire.WriteNotApplied, true},
		{"applied, wrapped", fmt.Errorf("ingest: %w", &Error{Code: ringwire.CodeUnavailable, Message: "x", Outcome: ringwire.WriteApplied}), ringwire.WriteApplied, true},
		{"declared unknown", fmt.Errorf("ingest: %w", declared), ringwire.WriteUnknown, true},
		{"declared unknown over a refusal that said not_applied", unknownWriteError(&Error{Code: ringwire.CodeUnavailable, Message: "x", Outcome: ringwire.WriteNotApplied}, [16]byte{2}), ringwire.WriteUnknown, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, stated := WriteOutcomeOf(c.err)
			if got != c.want || stated != c.stated {
				t.Fatalf("WriteOutcomeOf = (%q, %v), want (%q, %v)", got, stated, c.want, c.stated)
			}
		})
	}
}

// TestTheErrorCarriesTheWordOfTheFrame: each word reaches Error.Outcome and WriteOutcomeOf, and
// the unknown and unstated cases are declared unknown.
func TestTheErrorCarriesTheWordOfTheFrame(t *testing.T) {
	for _, c := range []struct {
		word      string
		want      ringwire.WriteOutcome
		stated    bool
		isUnknown bool
	}{
		{"applied", ringwire.WriteApplied, true, false},
		{"unknown", ringwire.WriteUnknown, true, true},
		{"", ringwire.WriteUnknown, true, true}, // declared unknown by the driver, whose word is unknown
	} {
		t.Run("push "+c.word, func(t *testing.T) {
			scene := newRouteScene(t)
			scene.client.retryWait = func(int) time.Duration { return 0 }
			scene.scriptKeyed("node-c", c.word)
			id := scene.keysOwnedBy("app", "node-c", 1)[0]
			_, err := scene.bucket("app").Push(testContext(t), id, "Purchases", Doc{"title": "book"})
			got, stated := WriteOutcomeOf(err)
			if got != c.want || stated != c.stated {
				t.Fatalf("WriteOutcomeOf = (%q, %v), want (%q, %v)", got, stated, c.want, c.stated)
			}
			if IsUnknownOutcome(err) != c.isUnknown {
				t.Fatalf("IsUnknownOutcome(%v) = %v, want %v", err, !c.isUnknown, c.isUnknown)
			}
			wantRefusal(t, err, ringwire.CodeUnavailable)
		})
	}
}

// TestTheLeastCertainWordOfAllSendsIsReported: the word describes one frame, so a call that sent
// more than once reports the least certain word of its sends, and resends only under its one id.
func TestTheLeastCertainWordOfAllSendsIsReported(t *testing.T) {
	t.Run("not_applied then applied stops and says applied", func(t *testing.T) {
		scene := newRouteScene(t)
		scene.client.retryWait = func(int) time.Duration { return 0 }
		scene.scriptKeyed("node-c", "not_applied", "applied")
		id := scene.keysOwnedBy("app", "node-c", 1)[0]
		requestID := scene.client.NextRequestID()
		_, err := scene.bucket("app").Push(testContext(t), id, "Purchases", Doc{"title": "book"}, WithRequestID(requestID))
		if word, stated := WriteOutcomeOf(err); !stated || word != ringwire.WriteApplied || IsUnknownOutcome(err) {
			t.Fatalf("the push returned %v (word %q, stated %v), want the refusal with applied", err, word, stated)
		}
		if ids := scene.keyedIDs("node-c"); len(ids) != 2 || ids[0] != requestID || ids[1] != requestID {
			t.Fatalf("the sends carried %x, want %x twice", ids, requestID)
		}
	})
	t.Run("not_applied then unknown is unknown", func(t *testing.T) {
		scene := newRouteScene(t)
		scene.client.retryWait = func(int) time.Duration { return 0 }
		scene.scriptKeyed("node-c", "not_applied", "unknown")
		id := scene.keysOwnedBy("app", "node-c", 1)[0]
		_, err := scene.bucket("app").Push(testContext(t), id, "Purchases", Doc{"title": "book"})
		if word, stated := WriteOutcomeOf(err); !stated || word != ringwire.WriteUnknown || !IsUnknownOutcome(err) {
			t.Fatalf("the push returned %v (word %q, stated %v), want it declared unknown", err, word, stated)
		}
	})
	t.Run("an applied first send and a hold on the resend is still applied", func(t *testing.T) {
		scene := newRouteScene(t)
		scene.client.retryWait = resendAtOnceThenWait
		scene.scriptKeyed("node-c", "applied", "not_applied", "not_applied", "not_applied")
		_, err := persistentInsert(t, scene, 150*time.Millisecond)
		wantRefusal(t, err, ringwire.CodeUnavailable)
		if word, stated := WriteOutcomeOf(err); !stated || word != ringwire.WriteApplied || IsUnknownOutcome(err) {
			t.Fatalf("the insert returned %v (word %q), want applied: the first send applied it, and the later word describes only its own frame", err, word)
		}
	})
	t.Run("not_applied until the deadline ends as the refusal, not as unknown", func(t *testing.T) {
		scene := newRouteScene(t)
		scene.client.retryWait = resendAtOnceThenWait
		scene.scriptKeyedForever("node-c", "not_applied")
		id := scene.keysOwnedBy("app", "node-c", 1)[0]
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		_, err := scene.bucket("app").Push(ctx, id, "Purchases", Doc{"title": "book"})
		wantRefusal(t, err, ringwire.CodeUnavailable)
		if word, stated := WriteOutcomeOf(err); !stated || word != ringwire.WriteNotApplied || IsUnknownOutcome(err) {
			t.Fatalf("the push returned %v (word %q), want not_applied and not unknown: every send said nothing was written", err, word)
		}
	})
}

// TestAReadAndAnAdminCommandDoNotReadTheMember: only a keyed write and a batch operation carry
// write_outcome, so a read keeps being resent and comes back with no word, and an admin command
// is declared unknown as before whatever word the frame holds.
func TestAReadAndAnAdminCommandDoNotReadTheMember(t *testing.T) {
	t.Run("a keyed read", func(t *testing.T) {
		scene := newRouteScene(t)
		scene.client.retryWait = resendAtOnceThenWait
		scene.scriptKeyedForever("node-c", "not_applied")
		id := scene.keysOwnedBy("app", "node-c", 1)[0]
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		_, err := scene.bucket("app").Get(ctx, id)
		wantRefusal(t, err, ringwire.CodeUnavailable)
		if word, stated := WriteOutcomeOf(err); stated {
			t.Fatalf("WriteOutcomeOf of a read's refusal = (%q, true), want not stated", word)
		}
		if IsUnknownOutcome(err) {
			t.Fatalf("IsUnknownOutcome(%v) = true, want false: a read has no write to be unsure of", err)
		}
	})
	t.Run("an admin write", func(t *testing.T) {
		var frames atomic.Int64
		server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
			if frame.Op != hoarddbwire.OpRingAdmin {
				return
			}
			frames.Add(1)
			conn.send(hoarddbwire.Frame{Op: hoarddbwire.OpError, ID: frame.ID, Payload: unavailablePayload(t, "not_applied")})
		})
		client := dialWith(t, server.options())
		client.retryWait = func(int) time.Duration { return 0 }
		_, err := client.AlterDatabase(testContext(t), "app", 2)
		wantRefusal(t, err, ringwire.CodeUnavailable)
		if !IsUnknownOutcome(err) {
			t.Fatalf("IsUnknownOutcome(%v) = false, want true: an admin command is not read for write_outcome", err)
		}
		var refusal *Error
		if errors.As(err, &refusal) && refusal.Outcome != "" {
			t.Fatalf("the admin refusal carries Outcome %q, want none", refusal.Outcome)
		}
		if got := frames.Load(); got != 1 {
			t.Fatalf("the server received %d admin frames, want 1: alter_database is not repeated", got)
		}
	})
}

// TestAMalformedWriteOutcomeIsAnUnusableAnswerForAWrite: a frame whose member the codec refuses
// is not a ring error, and for a write it is an answer the client could not use, so the outcome is
// unknown, and the text names the member.
func TestAMalformedWriteOutcomeIsAnUnusableAnswerForAWrite(t *testing.T) {
	scene := newRouteScene(t)
	scene.client.retryWait = func(int) time.Duration { return 0 }
	scene.members["node-c"].setOnKeyed(func(conn *fakeConn, frame hoarddbwire.Frame) bool {
		conn.send(hoarddbwire.Frame{Op: hoarddbwire.OpError, ID: frame.ID, Payload: unavailablePayload(t, "maybe")})
		return true
	})
	id := scene.keysOwnedBy("app", "node-c", 1)[0]
	_, err := scene.bucket("app").Push(testContext(t), id, "Purchases", Doc{"title": "book"})
	if err == nil || !strings.Contains(err.Error(), "write_outcome") {
		t.Fatalf("the push returned %v, want an error that names write_outcome", err)
	}
	if !IsUnknownOutcome(err) {
		t.Fatalf("IsUnknownOutcome(%v) = false, want true", err)
	}
	if got := len(scene.keyedIDs("node-c")); got != 1 {
		t.Fatalf("the owner received %d frames, want 1", got)
	}
}

// TestABatchKeepsTheLeastCertainWordPerOperation: an operation that applied on the first send and
// meets a hold on the resend keeps applied, and a frame sent under NoResend is sent once.
func TestABatchKeepsTheLeastCertainWordPerOperation(t *testing.T) {
	applied := ringwire.RingReply{WriteOutcome: "applied"}
	t.Run("a hold after an applied send", func(t *testing.T) {
		scene := newRouteScene(t)
		scene.client.retryWait = resendAtOnceThenWait
		// Each send answers the first operation's pair held; the frame is sent until the deadline.
		held := []batchAnswer{answerWord("not_applied"), answerWord("not_applied"), answerWord("not_applied")}
		scene.scriptBatch([]batchAnswer{answerReply(applied), answerWord("not_applied"), answerWord("not_applied")}, held, held, held)
		ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
		defer cancel()
		result, err := batchOfThree(t, scene).Send(ctx)
		if err != nil {
			t.Fatalf("Send returned %v, want the per-operation answers", err)
		}
		if word, stated := WriteOutcomeOf(result.Answers[0].Err); !stated || word != ringwire.WriteApplied {
			t.Fatalf("operation 0 carries %v (word %q), want applied: its first send applied it", result.Answers[0].Err, word)
		}
		if word, stated := WriteOutcomeOf(result.Answers[1].Err); !stated || word != ringwire.WriteNotApplied {
			t.Fatalf("operation 1 carries %v (word %q), want not_applied: every send of it said so", result.Answers[1].Err, word)
		}
	})
	t.Run("NoResend sends the frame once", func(t *testing.T) {
		scene := newRouteScene(t)
		scene.client.retryWait = func(int) time.Duration { return 0 }
		scene.client.opts.NoResend = true
		sent := scene.scriptBatch([]batchAnswer{answerReply(applied), answerWord("not_applied"), answerWord("not_applied")})
		result, err := batchOfThree(t, scene).Send(testContext(t))
		if err != nil {
			t.Fatalf("Send returned %v, want the per-operation answers", err)
		}
		if got := len(sent()); got != 1 {
			t.Fatalf("the owner received %d frames, want 1", got)
		}
		if word, _ := WriteOutcomeOf(result.Answers[1].Err); word != ringwire.WriteNotApplied {
			t.Fatalf("operation 1 carries word %q, want not_applied", word)
		}
	})
}

// Guards for three fixes: the trail spans the whole request id, a moved frame does not keep a stale
// not_applied, and the member is read only where the protocol requires it.

// TestTheTrailSpansASchemaRefreshOfOneRequestId: an idempotent insert answered unknown and then
// SCHEMA_NOT_CURRENT is sent again by Bucket.keyed under the same id; a later not_applied does not
// wipe what the first attempt left unknown.
func TestTheTrailSpansASchemaRefreshOfOneRequestId(t *testing.T) {
	scene := newRouteScene(t)
	scene.client.retryWait = resendAtOnceThenWait
	script := []string{"unknown", "schema"}
	for range 1000 {
		script = append(script, "not_applied")
	}
	scene.scriptKeyed("node-c", script...)
	_, err := persistentInsert(t, scene, 300*time.Millisecond)
	if word, stated := WriteOutcomeOf(err); !stated || word != ringwire.WriteUnknown || !IsUnknownOutcome(err) {
		t.Fatalf("the insert returned %v (word %q, stated %v), want unknown: its first send said unknown", err, word, stated)
	}
}

// TestAFinalRefusalKeepsWhatAnEarlierSendLeftUnknown: a write that ended on NO_QUORUM after an
// attempt answered unknown is unknown, not a plain refusal.
func TestAFinalRefusalKeepsWhatAnEarlierSendLeftUnknown(t *testing.T) {
	scene := newRouteScene(t)
	scene.client.retryWait = resendAtOnceThenWait
	script := []string{"unknown"}
	for range 1000 {
		script = append(script, "noquorum")
	}
	scene.scriptKeyed("node-c", script...)
	_, err := persistentInsert(t, scene, 300*time.Millisecond)
	if !IsUnknownOutcome(err) {
		t.Fatalf("the insert returned %v, want it declared unknown: an earlier send said unknown", err)
	}
}

// TestOnlyUnavailableCarriesAWordThroughTheDriver: a server that widens the member to another code
// does not pass a raw per-frame word through.
func TestOnlyUnavailableCarriesAWordThroughTheDriver(t *testing.T) {
	err := writeRefusalError(unavailablePayload(t, "noquorum+member"))
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Code != ringwire.CodeNoQuorum {
		t.Fatalf("got %v, want a NO_QUORUM refusal", err)
	}
	if refusal.Outcome != "" {
		t.Fatalf("Outcome is %q on NO_QUORUM, want none", refusal.Outcome)
	}
}

// TestAMovedFrameDoesNotKeepAStaleNotApplied: the first send refused op 0 not_applied and op 1
// for a stale header; the frame is sent again whole and that send ends in a transport error, so
// op 0 may have applied and its first word cannot stand.
func TestAMovedFrameDoesNotKeepAStaleNotApplied(t *testing.T) {
	applied := ringwire.RingReply{WriteOutcome: "applied"}
	scene := newRouteScene(t)
	scene.client.retryWait = func(int) time.Duration { return 0 }
	scene.scriptBatch([]batchAnswer{answerWord("not_applied"), answerWord("schema"), answerReply(applied)}, nil)
	result, err := batchOfThree(t, scene).Send(testContext(t))
	if err == nil {
		t.Fatal("Send returned no error, want the failure of the second send")
	}
	if word, stated := WriteOutcomeOf(result.Answers[0].Err); stated && word == ringwire.WriteNotApplied {
		t.Fatal("operation 0 still says not_applied, but the frame was sent again and that send may have applied it")
	}
}

// TestAWholeFrameUnavailableAppliedOnABatchIsDeclaredUnknown: a batch frame that applied and
// then answered UNAVAILABLE as a whole is declared unknown.
func TestAWholeFrameUnavailableAppliedOnABatchIsDeclaredUnknown(t *testing.T) {
	scene := newRouteScene(t)
	scene.client.retryWait = func(int) time.Duration { return 0 }
	scene.scriptBatch([]batchAnswer{{word: "applied", frame: true, isError: true}})
	_, err := batchOfThree(t, scene).Send(testContext(t))
	wantRefusal(t, err, ringwire.CodeUnavailable)
	if !IsUnknownOutcome(err) {
		t.Fatalf("IsUnknownOutcome(%v) = false, want true: a batch refused whole with applied is declared unknown", err)
	}
}

// TestAMalformedMemberOnAKeyedReadIsNotAnUnknownOutcome: a read frame is not read for the member.
func TestAMalformedMemberOnAKeyedReadIsNotAnUnknownOutcome(t *testing.T) {
	scene := newRouteScene(t)
	scene.members["node-c"].setOnKeyed(func(conn *fakeConn, frame hoarddbwire.Frame) bool {
		conn.send(hoarddbwire.Frame{Op: hoarddbwire.OpError, ID: frame.ID, Payload: unavailablePayload(t, "maybe")})
		return true
	})
	id := scene.keysOwnedBy("app", "node-c", 1)[0]
	_, err := scene.bucket("app").Get(testContext(t), id)
	if err == nil || IsUnknownOutcome(err) {
		t.Fatalf("the get returned %v (unknown %v), want a failure that is not an unknown outcome", err, IsUnknownOutcome(err))
	}
}

// adminScript answers each RING_ADMIN frame of a fake server from script ("ok" is a success reply
// for cmd, anything else an UNAVAILABLE carrying that word, "" none), then "ok" forever; the count
// of frames and the request ids they carried are kept.
type adminScript struct {
	mu    sync.Mutex
	seen  int
	ids   [][16]byte
	words []string
}

func (s *adminScript) frames() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seen
}

func (s *adminScript) handler(t *testing.T, cmd string) func(*fakeConn, hoarddbwire.Frame) {
	t.Helper()
	reply := ringwire.RingAdminReply{Cmd: cmd}
	switch cmd {
	case ringwire.AdminCreateBucket:
		reply.BucketID, reply.State, reply.DeclVersion, reply.SchemaVersionSeen = 7, "active", 1, 1
		reply.Fields = []ringwire.RingAdminReplyField{{ID: 1, Name: "Name", Type: "string"}}
	case ringwire.AdminCreateDatabase:
		reply.DatabaseID, reply.RF, reply.Storage = 3, 1, "disk"
	case ringwire.AdminAlterDatabase:
		reply.DatabaseID, reply.RF, reply.WasRF, reply.CopiesReady, reply.CopiesTotal = 3, 2, 1, 1, 1
	case ringwire.AdminDropBucket:
		reply.BucketID, reply.State = 7, "dropping"
	case ringwire.AdminDropDatabase:
		reply.DatabaseID, reply.State = 3, "dropping"
	}
	success, err := ringwire.EncodeRingAdminReply(reply)
	if err != nil {
		t.Fatal(err)
	}
	return func(conn *fakeConn, frame hoarddbwire.Frame) {
		if frame.Op != hoarddbwire.OpRingAdmin {
			return
		}
		s.mu.Lock()
		at := s.seen
		s.seen++
		s.ids = append(s.ids, frame.ID)
		word := "ok"
		if at < len(s.words) {
			word = s.words[at]
		} else if last := len(s.words) - 1; last >= 0 && strings.HasPrefix(s.words[last], "forever:") {
			word = s.words[last]
		}
		word = strings.TrimPrefix(word, "forever:")
		s.mu.Unlock()
		if word == "ok" {
			conn.send(hoarddbwire.Frame{Op: hoarddbwire.OpRingReply, ID: frame.ID, Payload: success})
			return
		}
		conn.send(hoarddbwire.Frame{Op: hoarddbwire.OpError, ID: frame.ID, Payload: unavailablePayload(t, word)})
	}
}

// TestAdminCreateNotAppliedIsRepeated: a create that was refused before its first step wrote
// anything (write_outcome not_applied) is sent again under its one request id, and when the
// refusals last until the deadline the caller gets the refusal itself, not an unknown outcome. A
// refusal that says unknown, says applied or says nothing is declared unknown as before, and
// drop_bucket and alter_database are not repeated whatever the word.
func TestAdminCreateNotAppliedIsRepeated(t *testing.T) {
	creates := map[string]func(c *Client, ctx context.Context) error{
		ringwire.AdminCreateBucket: func(c *Client, ctx context.Context) error {
			_, err := c.CreateBucket(ctx, "app", "User", []FieldDecl{{Name: "Name", Type: "string"}})
			return err
		},
		ringwire.AdminCreateDatabase: func(c *Client, ctx context.Context) error {
			_, err := c.CreateDatabase(ctx, "app", 1)
			return err
		},
	}
	for cmd, create := range creates {
		run := func(t *testing.T, words []string, timeout time.Duration) (*adminScript, error) {
			script := &adminScript{words: words}
			server := startFakeServer(t, script.handler(t, cmd))
			client := dialWith(t, server.options())
			// A few sends at once, then a wait longer than the deadline, so the call ends on the last refusal
			// and not on a send cut short by the deadline.
			client.retryWait = func(failures int) time.Duration {
				if failures <= 3 {
					return 0
				}
				return 5 * time.Second
			}
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			return script, create(client, ctx)
		}
		t.Run(cmd+": not_applied twice and then answered", func(t *testing.T) {
			script, err := run(t, []string{"not_applied", "not_applied"}, 5*time.Second)
			if err != nil {
				t.Fatalf("refused twice with not_applied and then answered, the create returned %v", err)
			}
			if got := script.frames(); got != 3 {
				t.Fatalf("the server received %d frames, want 3", got)
			}
			for _, id := range script.ids {
				if id != script.ids[0] {
					t.Fatalf("the sends carried %x, want one request id", script.ids)
				}
			}
		})
		t.Run(cmd+": not_applied until the deadline ends as the refusal", func(t *testing.T) {
			_, err := run(t, []string{"forever:not_applied"}, 150*time.Millisecond)
			wantRefusal(t, err, ringwire.CodeUnavailable)
			if word, stated := WriteOutcomeOf(err); !stated || word != ringwire.WriteNotApplied || IsUnknownOutcome(err) {
				t.Fatalf("the create returned %v (word %q), want not_applied and not unknown: every send said nothing was written", err, word)
			}
		})
		t.Run(cmd+": one unknown among the not_applied is unknown", func(t *testing.T) {
			_, err := run(t, []string{"not_applied", "unknown", "forever:not_applied"}, 150*time.Millisecond)
			wantRefusal(t, err, ringwire.CodeUnavailable)
			if !IsUnknownOutcome(err) {
				t.Fatalf("a create whose second send said unknown returned %v, want an unknown outcome", err)
			}
		})
		t.Run(cmd+": an unknown and then a decisive refusal returns the refusal", func(t *testing.T) {
			for word, code := range map[string]ringwire.Code{"conflict": ringwire.CodeConflict, "bucketexists": ringwire.CodeBucketExists, "noquorum": ringwire.CodeNoQuorum} {
				_, err := run(t, []string{"unknown", word, "forever:" + word}, 150*time.Millisecond)
				wantRefusal(t, err, code)
				if IsUnknownOutcome(err) {
					t.Fatalf("an unknown and then %s returned %v, want the refusal itself: the server refused before it applied anything, and an admin call has no request id to retry under", word, err)
				}
			}
		})
		t.Run(cmd+": an unknown outcome gives no advice a create cannot follow", func(t *testing.T) {
			_, err := run(t, []string{"forever:unknown"}, 150*time.Millisecond)
			if !IsUnknownOutcome(err) {
				t.Fatalf("a create refused unknown to the deadline returned %v, want an unknown outcome", err)
			}
			if strings.Contains(err.Error(), "WithRequestID") {
				t.Fatalf("the message %q tells an admin caller to pass WithRequestID, which an admin call does not take", err)
			}
		})
		t.Run(cmd+": STOPPING is repeated and ends as the refusal, or unknown after an unknown", func(t *testing.T) {
			script, err := run(t, []string{"stopping", "stopping"}, 5*time.Second)
			if err != nil || script.frames() != 3 {
				t.Fatalf("STOPPING twice and then answered: the create returned %v after %d frames, want success after 3", err, script.frames())
			}
			_, err = run(t, []string{"forever:stopping"}, 150*time.Millisecond)
			wantRefusal(t, err, ringwire.CodeStopping)
			if IsUnknownOutcome(err) {
				t.Fatalf("STOPPING until the deadline returned %v, want the refusal and not an unknown outcome", err)
			}
			_, err = run(t, []string{"unknown", "forever:stopping"}, 150*time.Millisecond)
			if !IsUnknownOutcome(err) {
				t.Fatalf("an unknown and then STOPPING returned %v, want an unknown outcome", err)
			}
		})
		t.Run(cmd+": applied and no member are declared unknown as before", func(t *testing.T) {
			for _, word := range []string{"applied", ""} {
				_, err := run(t, []string{"forever:" + word}, 100*time.Millisecond)
				if !IsUnknownOutcome(err) {
					t.Fatalf("a create refused with word %q returned %v, want an unknown outcome", word, err)
				}
			}
		})
	}
	once := map[string]func(c *Client, ctx context.Context) error{
		ringwire.AdminDropBucket: func(c *Client, ctx context.Context) error { return c.DropBucket(ctx, "app", "User", "User") },
		ringwire.AdminDropDatabase: func(c *Client, ctx context.Context) error {
			_, err := c.DropDatabase(ctx, "app", "app")
			return err
		},
		ringwire.AdminAlterDatabase: func(c *Client, ctx context.Context) error {
			_, err := c.AlterDatabase(ctx, "app", 2)
			return err
		},
	}
	for cmd, call := range once {
		t.Run(cmd+" is not repeated after STOPPING", func(t *testing.T) {
			script := &adminScript{words: []string{"stopping"}}
			server := startFakeServer(t, script.handler(t, cmd))
			client := dialWith(t, server.options())
			client.retryWait = func(int) time.Duration { return 0 }
			wantRefusal(t, call(client, testContext(t)), ringwire.CodeStopping)
			if got := script.frames(); got != 1 {
				t.Fatalf("the server received %d frames, want 1: %s is sent once", got, cmd)
			}
		})
		t.Run(cmd+" is not repeated after not_applied", func(t *testing.T) {
			script := &adminScript{words: []string{"not_applied"}}
			server := startFakeServer(t, script.handler(t, cmd))
			client := dialWith(t, server.options())
			client.retryWait = func(int) time.Duration { return 0 }
			err := call(client, testContext(t))
			wantRefusal(t, err, ringwire.CodeUnavailable)
			if !IsUnknownOutcome(err) {
				t.Fatalf("%s answered not_applied returned %v, want an unknown outcome: it is sent once and its word is not read", cmd, err)
			}
			if got := script.frames(); got != 1 {
				t.Fatalf("the server received %d frames, want 1", got)
			}
		})
	}
}

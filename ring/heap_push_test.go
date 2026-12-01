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
	"math"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// jobFields is userFields with a heapStore after Purchases.
func jobFields() []ringwire.RingAdminReplyField {
	return append(userFields(), ringwire.RingAdminReplyField{ID: 4, Name: "Jobs", Type: "heapStore"})
}

// heapServer answers describe_bucket with jobFields and every keyed write as applied, and sends what
// reached it to the returned channel-like slices through the callbacks.
func heapServer(t *testing.T, onKeyed func(frame hoarddbwire.Frame), onBatch func(frame hoarddbwire.Frame)) *fakeServer {
	t.Helper()
	return startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		switch frame.Op {
		case hoarddbwire.OpRingAdmin:
			request, err := ringwire.DecodeRingAdmin(frame.Payload)
			if err != nil {
				t.Error(err)
				return
			}
			adminReplyFrame(t, conn, frame, ringwire.RingAdminReply{Cmd: request.Cmd, BucketID: 77, State: "active",
				DeclVersion: 1, SchemaVersionSeen: 1, Fields: jobFields()})
		case hoarddbwire.OpRingKeyed:
			onKeyed(frame)
			payload, _ := ringwire.EncodeRingReply(ringwire.RingReply{WriteOutcome: "applied"})
			conn.reply(frame, payload)
		case hoarddbwire.OpRingBatch:
			onBatch(frame)
			applied := ringwire.RingReply{WriteOutcome: "applied"}
			payload, err := ringwire.EncodeRingReply(ringwire.RingReply{Outcome: "ok", Answers: []ringwire.RingAnswer{{Reply: &applied}}})
			if err != nil {
				t.Error(err)
				return
			}
			conn.reply(frame, payload)
		}
	})
}

// heapVectorArg is the {p, e, v} arg of the corpus's heap-push row.
func heapVectorArg(t *testing.T) []byte {
	t.Helper()
	request, _ := membershipVector(t, "ring store: push to a heapStore")
	decoded, err := ringwire.DecodeRingKeyed(request)
	if err != nil || len(decoded.Op.Fields) != 1 {
		t.Fatalf("the heap-push row decodes to %+v (%v)", decoded.Op, err)
	}
	return decoded.Op.Fields[0].Value
}

// TestPushHeapSendsTheVectorArg: [GUARD PushHeap writes a store verb push on the heapStore field whose
// arg is the corpus row's {p, e, v}, byte for byte].
func TestPushHeapSendsTheVectorArg(t *testing.T) {
	var got atomic.Pointer[ringwire.RingKeyedRequest]
	server := heapServer(t, func(frame hoarddbwire.Frame) {
		request, err := ringwire.DecodeRingKeyed(frame.Payload)
		if err != nil {
			t.Error(err)
			return
		}
		got.Store(&request)
	}, func(hoarddbwire.Frame) {})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	result, err := client.Bucket("db", "User").PushHeap(testContext(t), "ada", "Jobs", "job-1", 7, bson.D{{Key: "Task", Value: "send"}, {Key: "Tries", Value: int32(0)}})
	if err != nil || !result.Applied() {
		t.Fatalf("PushHeap = %+v, %v", result, err)
	}
	request := got.Load()
	if request == nil || request.Op.Class != ringwire.OpStoreVerb || len(request.Op.Fields) != 1 {
		t.Fatalf("PushHeap sent %+v, want one store verb", request)
	}
	field := request.Op.Fields[0]
	if field.FieldID != 4 || field.Verb != ringwire.VerbPush {
		t.Errorf("PushHeap sent field %d verb %d, want field 4 and push", field.FieldID, field.Verb)
	}
	if want := heapVectorArg(t); string(field.Value) != string(want) {
		t.Errorf("PushHeap sent the arg\n  %x\nand the vector's is\n  %x", field.Value, want)
	}
}

// TestPushHeapAndPushRefuseTheOtherStoreTypeBeforeSending: [GUARD Push on a heapStore names PushHeap,
// PushHeap on a fifoStore names Push, and the lowest int64 priority is refused; nothing is sent].
func TestPushHeapAndPushRefuseTheOtherStoreTypeBeforeSending(t *testing.T) {
	var sent atomic.Int64
	server := heapServer(t, func(hoarddbwire.Frame) { sent.Add(1) }, func(hoarddbwire.Frame) { sent.Add(1) })
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	users := client.Bucket("db", "User")
	element := bson.D{{Key: "Task", Value: "send"}}
	_, err = users.Push(testContext(t), "ada", "Jobs", element)
	if err == nil || !strings.Contains(err.Error(), "heapStore") || !strings.Contains(err.Error(), "PushHeap") {
		t.Errorf("Push on a heapStore gave %v, want a refusal that names the type and PushHeap", err)
	}
	_, err = users.PushHeap(testContext(t), "ada", "Purchases", "job-1", 1, element)
	if err == nil || !strings.Contains(err.Error(), "fifoStore") || !strings.Contains(err.Error(), "use Push") {
		t.Errorf("PushHeap on a fifoStore gave %v, want a refusal that names the type and Push", err)
	}
	_, err = users.PushHeap(testContext(t), "ada", "Jobs", "job-1", math.MinInt64, element)
	if err == nil || !strings.Contains(err.Error(), "must be between") {
		t.Errorf("PushHeap with the lowest priority gave %v, want the priority refusal", err)
	}
	if sent.Load() != 0 {
		t.Errorf("%d frames reached the server", sent.Load())
	}
}

// TestPushHeapQueuesInABatch: [GUARD a PushHeap on a bucket made by In queues, returns a zero result, and
// the batch carries the same {p, e, v} arg].
func TestPushHeapQueuesInABatch(t *testing.T) {
	var got atomic.Pointer[ringwire.RingBatchRequest]
	server := heapServer(t, func(hoarddbwire.Frame) {}, func(frame hoarddbwire.Frame) {
		request, err := ringwire.DecodeRingBatch(frame.Payload)
		if err != nil {
			t.Error(err)
			return
		}
		got.Store(&request)
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	batch := client.NewBatch()
	queued, err := client.Bucket("db", "User").In(batch).PushHeap(testContext(t), "ada", "Jobs", "job-1", 7, bson.D{{Key: "Task", Value: "send"}, {Key: "Tries", Value: int32(0)}})
	if err != nil || queued.Applied() || batch.Len() != 1 {
		t.Fatalf("queued PushHeap = %+v, %v with %d queued; want a zero result and one queued operation", queued, err, batch.Len())
	}
	if _, err := batch.Send(testContext(t)); err != nil {
		t.Fatal(err)
	}
	request := got.Load()
	if request == nil || len(request.Ops) != 1 || len(request.Ops[0].Fields) != 1 || request.Ops[0].Fields[0].Verb != ringwire.VerbPush {
		t.Fatalf("the batch carried %+v, want one push", request)
	}
	if want := heapVectorArg(t); string(request.Ops[0].Fields[0].Value) != string(want) {
		t.Errorf("the batch carried the arg\n  %x\nand the vector's is\n  %x", request.Ops[0].Fields[0].Value, want)
	}
}

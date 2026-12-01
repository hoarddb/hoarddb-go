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
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// manyFields is jobFields with a hashStore after Jobs: a fifoStore (3), a heapStore (4) and a hashStore (5).
func manyFields() []ringwire.RingAdminReplyField {
	return append(jobFields(), ringwire.RingAdminReplyField{ID: 5, Name: "Friends", Type: "hashStore"})
}

// manyServer answers describe_bucket with manyFields. A keyed write is passed to onKeyed and answered applied,
// unless refuse is set: then it is refused INVALID_ARGUMENT with that text. A batch goes to onBatch.
func manyServer(t *testing.T, refuse string, onKeyed func(ringwire.RingKeyedRequest), onBatch func(ringwire.RingBatchRequest)) *fakeServer {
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
				DeclVersion: 1, SchemaVersionSeen: 1, Fields: manyFields()})
		case hoarddbwire.OpRingKeyed:
			request, err := ringwire.DecodeRingKeyed(frame.Payload)
			if err != nil {
				t.Error(err)
				return
			}
			onKeyed(request)
			if refuse != "" {
				conn.refuse(frame, ringwire.CodeInvalidArgument, refuse)
				return
			}
			payload, _ := ringwire.EncodeRingReply(ringwire.RingReply{WriteOutcome: "applied"})
			conn.reply(frame, payload)
		case hoarddbwire.OpRingBatch:
			request, err := ringwire.DecodeRingBatch(frame.Payload)
			if err != nil {
				t.Error(err)
				return
			}
			onBatch(request)
			applied := ringwire.RingReply{WriteOutcome: "applied"}
			answers := make([]ringwire.RingAnswer, len(request.Ops))
			for i := range answers {
				answers[i] = ringwire.RingAnswer{Reply: &applied}
			}
			payload, err := ringwire.EncodeRingReply(ringwire.RingReply{Outcome: "ok", Answers: answers})
			if err != nil {
				t.Error(err)
				return
			}
			conn.reply(frame, payload)
		}
	})
}

// The lists of the corpus's push many and put many rows (cmd/gen-testvectors ring_many_cases.go), so the args a
// call sends are held to the server's rows byte for byte.
func vectorPurchases() []any {
	return []any{bson.D{{Key: "Item", Value: "coffee"}, {Key: "Qty", Value: int32(1)}}, bson.D{{Key: "Item", Value: "tea"}, {Key: "Qty", Value: int32(2)}},
		bson.D{{Key: "Item", Value: "cake"}, {Key: "Qty", Value: int32(1)}}}
}

func vectorJobs() []HeapEntry {
	return []HeapEntry{
		{EntryID: "job-1", Priority: 7, Element: bson.D{{Key: "Task", Value: "send"}, {Key: "Tries", Value: int32(0)}}},
		{EntryID: "job-2", Priority: 3, Element: bson.D{{Key: "Task", Value: "resize"}, {Key: "Tries", Value: int32(0)}}},
		{EntryID: "job-3", Priority: 7, Element: bson.D{{Key: "Task", Value: "index"}, {Key: "Tries", Value: int32(1)}}}}
}

func vectorFriends() []KeyedEntry {
	return []KeyedEntry{{Key: "grace", Element: bson.D{{Key: "Since", Value: int32(2024)}}}, {Key: "alan", Element: bson.D{{Key: "Since", Value: int32(2023)}}},
		{Key: "linus", Element: bson.D{{Key: "Since", Value: int32(2022)}}}}
}

// manyVectorArg is the arg of the corpus row called name.
func manyVectorArg(t *testing.T, name string) (field ringwire.FieldOp) {
	t.Helper()
	request, _ := membershipVector(t, name)
	decoded, err := ringwire.DecodeRingKeyed(request)
	if err != nil || len(decoded.Op.Fields) != 1 {
		t.Fatalf("the row %q decodes to %+v (%v)", name, decoded.Op, err)
	}
	return decoded.Op.Fields[0]
}

// TestManyVerbsSendTheVectorArgs: [GUARD PushMany, PushHeapMany and PutMany each write a store verb 6 or 7 on the
// field, with the arg of the corpus row, byte for byte, and answer the ordinary write acknowledgement].
func TestManyVerbsSendTheVectorArgs(t *testing.T) {
	var got atomic.Pointer[ringwire.RingKeyedRequest]
	server := manyServer(t, "", func(request ringwire.RingKeyedRequest) { got.Store(&request) }, func(ringwire.RingBatchRequest) {})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	users := client.Bucket("db", "User")
	for _, call := range []struct {
		name  string
		field uint16
		verb  byte
		row   string
		send  func() (WriteResult, error)
	}{
		{"PushMany", 3, ringwire.VerbPushMany, "ring store: push many to a fifoStore", func() (WriteResult, error) {
			return users.PushMany(testContext(t), "ada", "Purchases", vectorPurchases())
		}},
		{"PushHeapMany", 4, ringwire.VerbPushMany, "ring store: push many to a heapStore", func() (WriteResult, error) {
			return users.PushHeapMany(testContext(t), "ada", "Jobs", vectorJobs())
		}},
		{"PutMany", 5, ringwire.VerbPutMany, "ring store: put many to a hashStore", func() (WriteResult, error) {
			return users.PutMany(testContext(t), "ada", "Friends", vectorFriends())
		}},
	} {
		got.Store(nil)
		result, err := call.send()
		if err != nil || !result.Applied() {
			t.Fatalf("%s = %+v, %v", call.name, result, err)
		}
		request := got.Load()
		if request == nil || request.Op.Class != ringwire.OpStoreVerb || len(request.Op.Fields) != 1 {
			t.Fatalf("%s sent %+v, want one store verb", call.name, request)
		}
		field := request.Op.Fields[0]
		if field.FieldID != call.field || field.Verb != call.verb {
			t.Errorf("%s sent field %d verb %d, want field %d verb %d", call.name, field.FieldID, field.Verb, call.field, call.verb)
		}
		if want := manyVectorArg(t, call.row); string(field.Value) != string(want.Value) || field.Verb != want.Verb {
			t.Errorf("%s sent the arg\n  %x\nand the vector's is\n  %x", call.name, field.Value, want.Value)
		}
	}
}

// TestStoreHandleSendsTheSameManyArgs: [GUARD the three methods of a Store handle send what the Bucket's do].
func TestStoreHandleSendsTheSameManyArgs(t *testing.T) {
	var sent []ringwire.FieldOp
	server := manyServer(t, "", func(request ringwire.RingKeyedRequest) { sent = append(sent, request.Op.Fields...) }, func(ringwire.RingBatchRequest) {})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	users := client.Bucket("db", "User")
	entity := users.Entity("ada")
	for _, send := range []func() error{
		func() error {
			_, err := entity.Store("Purchases").PushMany(testContext(t), vectorPurchases())
			return err
		},
		func() error { _, err := entity.Store("Jobs").PushHeapMany(testContext(t), vectorJobs()); return err },
		func() error {
			_, err := users.Field("ada", "Friends").PutMany(testContext(t), vectorFriends())
			return err
		},
	} {
		if err := send(); err != nil {
			t.Fatal(err)
		}
	}
	rows := []string{"ring store: push many to a fifoStore", "ring store: push many to a heapStore", "ring store: put many to a hashStore"}
	if len(sent) != len(rows) {
		t.Fatalf("%d writes reached the server, want %d", len(sent), len(rows))
	}
	for i, row := range rows {
		if want := manyVectorArg(t, row); string(sent[i].Value) != string(want.Value) {
			t.Errorf("the Store handle's %s sent\n  %x\nand the vector's is\n  %x", row, sent[i].Value, want.Value)
		}
	}
}

// TestManyVerbsRefuseTheOtherStoreTypeBeforeSending: [GUARD each many verb on a field of a type it does not work on is
// refused by the client, naming the field's type and the method that fits; nothing is sent].
func TestManyVerbsRefuseTheOtherStoreTypeBeforeSending(t *testing.T) {
	var sent atomic.Int64
	server := manyServer(t, "", func(ringwire.RingKeyedRequest) { sent.Add(1) }, func(ringwire.RingBatchRequest) { sent.Add(1) })
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	users := client.Bucket("db", "User")
	for _, c := range []struct {
		name string
		send func() error
		want []string
	}{
		{"PushMany on a heapStore", func() error { _, err := users.PushMany(testContext(t), "ada", "Jobs", vectorPurchases()); return err }, []string{"heapStore", "PushHeapMany"}},
		{"PushMany on a hashStore", func() error {
			_, err := users.PushMany(testContext(t), "ada", "Friends", vectorPurchases())
			return err
		}, []string{"hashStore", "PutMany"}},
		{"PushHeapMany on a fifoStore", func() error {
			_, err := users.PushHeapMany(testContext(t), "ada", "Purchases", vectorJobs())
			return err
		}, []string{"fifoStore", "use PushMany"}},
		{"PutMany on a fifoStore", func() error { _, err := users.PutMany(testContext(t), "ada", "Purchases", vectorFriends()); return err }, []string{"fifoStore", "use PushMany"}},
		{"PutMany on a heapStore", func() error { _, err := users.PutMany(testContext(t), "ada", "Jobs", vectorFriends()); return err }, []string{"heapStore", "PushHeapMany"}},
	} {
		err := c.send()
		if err == nil {
			t.Errorf("%s was sent", c.name)
			continue
		}
		for _, fragment := range c.want {
			if !strings.Contains(err.Error(), fragment) {
				t.Errorf("%s gave %q, want it to contain %q", c.name, err, fragment)
			}
		}
	}
	if sent.Load() != 0 {
		t.Errorf("%d frames reached the server", sent.Load())
	}
}

// TestManyVerbsRefuseTheBoundsBeforeSending: [GUARD 1,001 elements, no element and a bad element are refused before
// anything is sent, in the words the server's edge uses (R1, R1a, R2)].
func TestManyVerbsRefuseTheBoundsBeforeSending(t *testing.T) {
	var sent atomic.Int64
	server := manyServer(t, "", func(ringwire.RingKeyedRequest) { sent.Add(1) }, func(ringwire.RingBatchRequest) { sent.Add(1) })
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	users := client.Bucket("db", "User")
	many := make([]any, ringwire.MaxManyElements+1)
	keyed := make([]KeyedEntry, len(many))
	for i := range many {
		many[i] = bson.D{{Key: "n", Value: int32(i)}}
		keyed[i] = KeyedEntry{Key: "k", Element: many[i]}
	}
	_, err = users.PushMany(testContext(t), "ada", "Purchases", many)
	if err == nil || !strings.Contains(err.Error(), "push many takes 1 to 1000 elements and an arg of at most 1048576 bytes in one call, and this one has 1001 elements") {
		t.Errorf("1001 elements gave %v, want R1", err)
	}
	_, err = users.PutMany(testContext(t), "ada", "Friends", keyed)
	if err == nil || !strings.Contains(err.Error(), "put many takes 1 to 1000 elements") {
		t.Errorf("1001 keyed elements gave %v, want R1", err)
	}
	_, err = users.PushMany(testContext(t), "ada", "Purchases", nil)
	if err == nil || !strings.Contains(err.Error(), "push many takes 1 to 1000 elements and this one has none") {
		t.Errorf("no elements gave %v, want R1a", err)
	}
	_, err = users.PutMany(testContext(t), "ada", "Friends", []KeyedEntry{{Key: "grace", Element: bson.D{{Key: "a", Value: int32(1)}}}, {Key: "", Element: bson.D{{Key: "a", Value: int32(1)}}}})
	if err == nil || !strings.Contains(err.Error(), "element 1 (kvs[1]): ") || !strings.Contains(err.Error(), `"k" is 0 bytes and must be 1 to 1024 bytes`) {
		t.Errorf("an empty key gave %v, want R2 naming element 1", err)
	}
	_, err = users.PushMany(testContext(t), "ada", "Purchases", []any{bson.D{{Key: "a", Value: int32(1)}}, 42})
	if err == nil {
		t.Errorf("an element that is not a document was sent")
	}
	if sent.Load() != 0 {
		t.Errorf("%d frames reached the server", sent.Load())
	}
}

// TestAManyRefusalComesBackAsTheServersText: [GUARD the owner's refusal of a whole call (a key named twice) is the
// driver's typed *Error with the server's code and text unchanged].
func TestAManyRefusalComesBackAsTheServersText(t *testing.T) {
	text := `put many on field "Friends" of bucket "User" in database "db": elements 0 and 2 both name key "grace". Nothing was written: no element of this call is stored. Give each key once, keeping the value you want, and send the call again.`
	server := manyServer(t, text, func(ringwire.RingKeyedRequest) {}, func(ringwire.RingBatchRequest) {})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	grace := bson.D{{Key: "Since", Value: int32(1)}}
	_, err = client.Bucket("db", "User").PutMany(testContext(t), "ada", "Friends", []KeyedEntry{{Key: "grace", Element: grace}, {Key: "alan", Element: grace}, {Key: "grace", Element: grace}})
	var refusal *Error
	if !errors.As(err, &refusal) || refusal.Code != ringwire.CodeInvalidArgument || refusal.Message != text {
		t.Fatalf("the repeated key gave %v, want the typed refusal carrying %q", err, text)
	}
}

// TestManyVerbsQueueInABatch: [GUARD the three verbs queue on a bucket made by In, return a zero result, and the
// batch carries the same args].
func TestManyVerbsQueueInABatch(t *testing.T) {
	var got atomic.Pointer[ringwire.RingBatchRequest]
	server := manyServer(t, "", func(ringwire.RingKeyedRequest) {}, func(request ringwire.RingBatchRequest) { got.Store(&request) })
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	batch := client.NewBatch()
	users := client.Bucket("db", "User").In(batch)
	for _, queue := range []func() (WriteResult, error){
		func() (WriteResult, error) {
			return users.PushMany(testContext(t), "ada", "Purchases", vectorPurchases())
		},
		func() (WriteResult, error) { return users.PushHeapMany(testContext(t), "ada", "Jobs", vectorJobs()) },
		func() (WriteResult, error) { return users.PutMany(testContext(t), "ada", "Friends", vectorFriends()) },
	} {
		if queued, err := queue(); err != nil || queued.Applied() {
			t.Fatalf("a queued many verb gave %+v, %v; want a zero result", queued, err)
		}
	}
	if batch.Len() != 3 {
		t.Fatalf("%d operations queued, want 3", batch.Len())
	}
	result, err := batch.Send(testContext(t))
	if err != nil || result.Outcome != "ok" || len(result.Answers) != 3 {
		t.Fatalf("Send = %+v, %v", result, err)
	}
	request := got.Load()
	if request == nil || len(request.Ops) != 3 {
		t.Fatalf("the batch carried %+v, want three operations", request)
	}
	rows := []string{"ring store: push many to a fifoStore", "ring store: push many to a heapStore", "ring store: put many to a hashStore"}
	for i, row := range rows {
		want := manyVectorArg(t, row)
		if field := request.Ops[i].Fields[0]; field.Verb != want.Verb || string(field.Value) != string(want.Value) {
			t.Errorf("operation %d of the batch carried verb %d and\n  %x\nthe vector's %s is verb %d and\n  %x", i, field.Verb, field.Value, row, want.Verb, want.Value)
		}
	}
}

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
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// The rows "ring bucket: nearest ..." of the shared vectors are written by the server's own
// codec. Each is one exchange: the bytes of a bucket-wide nearest and what the server answers.
const driverVectorsPath = "../testdata/driver-vectors/v1.json"

// nearestRow is the part of one row this test reads.
type nearestRow struct {
	Name    string `json:"name"`
	Request struct {
		PayloadHex string `json:"payload_hex"`
	} `json:"request"`
	Response struct {
		Opcode     byte   `json:"opcode"`
		PayloadHex string `json:"payload_hex"`
	} `json:"response"`
	Error *struct {
		Name            string   `json:"name"`
		MessageContains []string `json:"message_contains"`
	} `json:"error"`
}

func bucketNearestRows(t *testing.T) map[string]nearestRow {
	t.Helper()
	raw, err := os.ReadFile(driverVectorsPath)
	if err != nil {
		t.Fatalf("reading the driver vectors: %v", err)
	}
	var corpus struct {
		Vectors []nearestRow `json:"vectors"`
	}
	if err := json.Unmarshal(raw, &corpus); err != nil {
		t.Fatalf("decoding %s: %v", driverVectorsPath, err)
	}
	rows := map[string]nearestRow{}
	for _, row := range corpus.Vectors {
		if strings.HasPrefix(row.Name, "ring bucket: nearest") {
			rows[row.Name] = row
		}
	}
	return rows
}

// nearestFake is a server for the bucket of the rows, Article { Title string, Lang string,
// Embedding vector(3) (field id 4), Loose vector, Memories hashStore }, under the rows' bucket
// id and versions. It keeps the payload of every keyed request and answers it with answer.
type nearestFake struct {
	lock   sync.Mutex
	sent   [][]byte
	answer hoarddbwire.Frame
}

func (f *nearestFake) take(t *testing.T) []byte {
	t.Helper()
	f.lock.Lock()
	defer f.lock.Unlock()
	if len(f.sent) != 1 {
		t.Fatalf("the server was sent %d keyed requests, want exactly 1", len(f.sent))
	}
	payload := f.sent[0]
	f.sent = nil
	return payload
}

func (f *nearestFake) answerWith(op hoarddbwire.Opcode, payload []byte) {
	f.lock.Lock()
	defer f.lock.Unlock()
	f.answer = hoarddbwire.Frame{Op: op, Payload: payload}
}

func nearestClient(t *testing.T) (*Bucket, *nearestFake) {
	t.Helper()
	fake := &nearestFake{}
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		if frame.Op == hoarddbwire.OpRingAdmin {
			request, err := ringwire.DecodeRingAdmin(frame.Payload)
			if err != nil {
				t.Error(err)
				return
			}
			adminReplyFrame(t, conn, frame, ringwire.RingAdminReply{Cmd: request.Cmd, BucketID: 0x1f4a2c9b7de30017, State: "active", DeclVersion: 1, SchemaVersionSeen: 1,
				Fields: []ringwire.RingAdminReplyField{{ID: 1, Name: "_id_", Type: "string"}, {ID: 2, Name: "Title", Type: "string"}, {ID: 3, Name: "Lang", Type: "string"},
					{ID: 4, Name: "Embedding", Type: "vector(3)"}, {ID: 5, Name: "Loose", Type: "vector"}, {ID: 6, Name: "Memories", Type: "hashStore"}}})
			return
		}
		fake.lock.Lock()
		fake.sent = append(fake.sent, frame.Payload)
		answer := fake.answer
		fake.lock.Unlock()
		answer.ID = frame.ID
		conn.send(answer)
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	closeAtCleanup(t, client)
	return client.Bucket("app", "Article"), fake
}

func rowBytes(t *testing.T, text string) []byte {
	t.Helper()
	raw, err := hex.DecodeString(text)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// Every row of the bucket-wide nearest: the driver writes the row's request (after the prologue,
// which carries this client's own epoch and deadline) and reads the row's answer.
func TestNearestAllMatchesTheSharedRows(t *testing.T) {
	rows := bucketNearestRows(t)
	articles, fake := nearestClient(t)
	ctx := testContext(t)
	unitX := Vector([]float32{1, 0, 0})
	calls := []struct {
		row              string
		query            NearestQuery
		ids              []string
		scores           []float64
		scanned, skipped int
	}{
		{row: "ring bucket: nearest documents by a vector field", query: NearestQuery{Vector: unitX, K: 2},
			ids: []string{"a1", "a7"}, scores: []float64{1, 0.6000000238418579}, scanned: 5, skipped: 1},
		{row: "ring bucket: nearest documents among those a filter keeps", query: NearestQuery{Vector: unitX, K: 2, Metric: "cosine", Filter: bson.D{{Key: "Lang", Value: "en"}}},
			ids: []string{"a1", "a7"}, scores: []float64{1, 0.6000000238418579}, scanned: 3, skipped: 0},
		{row: "ring bucket: nearest with a query of another dimension", query: NearestQuery{Vector: Vector([]float32{1, 0}), K: 2}},
	}
	if len(rows) != len(calls) {
		t.Errorf("the vectors hold %d rows named \"ring bucket: nearest ...\" and this test sends %d; every row needs a call here", len(rows), len(calls))
	}
	for _, call := range calls {
		t.Run(call.row, func(t *testing.T) {
			row, ok := rows[call.row]
			if !ok {
				t.Fatalf("the driver vectors hold no row %q", call.row)
			}
			fake.answerWith(hoarddbwire.Opcode(row.Response.Opcode), rowBytes(t, row.Response.PayloadHex))
			result, err := articles.NearestAll(ctx, "Embedding", call.query)
			sent, want := fake.take(t), rowBytes(t, row.Request.PayloadHex)
			if !bytes.Equal(sent[ringwire.RingPrologueLen:], want[ringwire.RingPrologueLen:]) {
				t.Fatalf("the request differs from the row's after the prologue\n got %x\nwant %x", sent[ringwire.RingPrologueLen:], want[ringwire.RingPrologueLen:])
			}
			if row.Error != nil {
				var refusal *Error
				if !errors.As(err, &refusal) || refusal.Code.String() != row.Error.Name {
					t.Fatalf("NearestAll answered %+v, %v; want the server's %s", result, err, row.Error.Name)
				}
				for _, part := range row.Error.MessageContains {
					if !strings.Contains(refusal.Message, part) {
						t.Errorf("the refusal %q does not contain %q", refusal.Message, part)
					}
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var ids []string
			for _, document := range result.Elements {
				ids = append(ids, document.Lookup("_id_").StringValue())
			}
			if !slices.Equal(ids, call.ids) || !slices.Equal(result.Scores, call.scores) {
				t.Errorf("documents %v with scores %v; want %v with %v, best first", ids, result.Scores, call.ids, call.scores)
			}
			if result.Scanned != call.scanned || result.Skipped != call.skipped || len(result.Keys) != 0 {
				t.Errorf("scanned %d, skipped %d, keys %v; want %d, %d and no keys (a document's id is its _id_)", result.Scanned, result.Skipped, result.Keys, call.scanned, call.skipped)
			}
			_, embedding, ok := result.Elements[0].Lookup("Embedding").BinaryOK()
			if values, err := VectorValues(embedding); !ok || err != nil || !slices.Equal(values, []float32{1, 0, 0}) {
				t.Errorf("the best document's Embedding reads %v, %v; want the vector (1, 0, 0)", values, err)
			}
		})
	}
}

// The defaults are the store nearest's: k 10 and cosine. Each metric is its own byte, and a bare
// vector field takes a query of any length.
func TestNearestAllSendsDefaultsAndEveryMetric(t *testing.T) {
	articles, fake := nearestClient(t)
	ctx := testContext(t)
	found, zero := false, int32(0)
	empty, err := ringwire.EncodeRingReply(ringwire.RingReply{Found: &found, Scanned: &zero, Skipped: &zero})
	if err != nil {
		t.Fatal(err)
	}
	fake.answerWith(hoarddbwire.OpRingReply, empty)
	rows := []struct {
		name   string
		field  string
		query  NearestQuery
		id     uint16
		metric byte
		k      uint8
	}{
		{"defaults", "Embedding", NearestQuery{Vector: Vector([]float32{1, 0, 0})}, 4, ringwire.RingMetricCosine, 10},
		{"dot, k 100", "Embedding", NearestQuery{Vector: Vector([]float32{1, 0, 0}), Metric: "dot", K: 100}, 4, ringwire.RingMetricDot, 100},
		{"l2 on a bare vector field", "Loose", NearestQuery{Vector: Vector([]float32{1, 0}), Metric: "l2", K: 1}, 5, ringwire.RingMetricL2, 1},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			result, err := articles.NearestAll(ctx, row.field, row.query)
			if err != nil {
				t.Fatal(err)
			}
			if len(result.Elements) != 0 || len(result.Scores) != 0 || result.Scanned != 0 {
				t.Errorf("an empty bucket answered %+v; want no documents and scanned 0, not an error", result)
			}
			request, err := ringwire.DecodeRingKeyed(fake.take(t))
			if err != nil || request.Read == nil || !ringwire.IsBucketNearest(*request.Read) {
				t.Fatalf("the request is not a bucket-wide nearest: %+v, %v", request, err)
			}
			read := request.Read
			if read.FieldID != row.id || read.Nearest.Metric != row.metric || read.Nearest.K != row.k || read.Nearest.Field != "" || read.Nearest.Filter != nil {
				t.Errorf("field id %d, nearest %+v; want field id %d, metric %d, k %d, no name and no filter", read.FieldID, *read.Nearest, row.id, row.metric, row.k)
			}
			if !bytes.Equal(read.Nearest.Vector, row.query.Vector) {
				t.Errorf("vector %x, want %x", read.Nearest.Vector, row.query.Vector)
			}
		})
	}
}

// What the driver refuses before a frame is written, each naming the fix.
func TestNearestAllRefusesBeforeSending(t *testing.T) {
	articles, fake := nearestClient(t)
	ctx := testContext(t)
	unitX := Vector([]float32{1, 0, 0})
	refused := []struct {
		name string
		call func() error
		want []string
	}{
		{"an element field name", func() error {
			_, err := articles.NearestAll(ctx, "Embedding", NearestQuery{Vector: unitX, Field: "Vector"})
			return err
		}, []string{"Field", "Bucket.Nearest"}},
		{"k 101", func() error {
			_, err := articles.NearestAll(ctx, "Embedding", NearestQuery{Vector: unitX, K: 101})
			return err
		}, []string{"k 101", "1 to 100"}},
		{"a metric it does not have", func() error {
			_, err := articles.NearestAll(ctx, "Embedding", NearestQuery{Vector: unitX, Metric: "manhattan"})
			return err
		}, []string{"cosine, dot or l2"}},
		{"no vector", func() error { _, err := articles.NearestAll(ctx, "Embedding", NearestQuery{}); return err }, []string{"0 bytes"}},
		{"a filter that is not a document", func() error {
			_, err := articles.NearestAll(ctx, "Embedding", NearestQuery{Vector: unitX, Filter: "en"})
			return err
		}, []string{"filter", "Lang"}},
		{"a store field", func() error { _, err := articles.NearestAll(ctx, "Memories", NearestQuery{Vector: unitX}); return err },
			[]string{"Memories", "hashStore", "Bucket.Nearest", "Embedding vector(3), Loose vector"}},
		{"a scalar that is not a vector", func() error { _, err := articles.NearestAll(ctx, "Title", NearestQuery{Vector: unitX}); return err },
			[]string{"Title", "string", "alter bucket Article in app { add <NewField> vector(1536) }"}},
		{"a field the bucket does not declare", func() error { _, err := articles.NearestAll(ctx, "Embeding", NearestQuery{Vector: unitX}); return err },
			[]string{"Embeding", "Embedding vector(3), Loose vector"}},
		{"a filter on one document's store", func() error {
			_, err := articles.Nearest(ctx, "a1", "Memories", NearestQuery{Vector: unitX, Filter: bson.D{{Key: "Lang", Value: "en"}}})
			return err
		}, []string{"Filter", "NearestAll"}},
	}
	for _, row := range refused {
		err := row.call()
		if err == nil {
			t.Errorf("%s: answered, want it refused before sending", row.name)
			continue
		}
		for _, part := range row.want {
			if !strings.Contains(err.Error(), part) {
				t.Errorf("%s: %q does not contain %q", row.name, err, part)
			}
		}
	}
	fake.lock.Lock()
	defer fake.lock.Unlock()
	if len(fake.sent) != 0 {
		t.Errorf("%d keyed requests were sent for calls the driver refuses itself", len(fake.sent))
	}
}

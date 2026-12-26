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
	"strings"
	"sync"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// aggregateFake is a server for a bucket User { Name string, Purchases fifoStore (field id 5) }
// that keeps every keyed request it decoded and answers each with answer's reply.
type aggregateFake struct {
	lock   sync.Mutex
	reads  []ringwire.RingRead
	raw    [][]byte
	answer func(read ringwire.RingRead) ringwire.RingReply
}

func (f *aggregateFake) sent(t *testing.T) (ringwire.RingRead, []byte) {
	t.Helper()
	f.lock.Lock()
	defer f.lock.Unlock()
	if len(f.reads) != 1 {
		t.Fatalf("the server was sent %d keyed reads, want exactly 1", len(f.reads))
	}
	read, raw := f.reads[0], f.raw[0]
	f.reads, f.raw = nil, nil
	return read, raw
}

func aggregateClient(t *testing.T, answer func(read ringwire.RingRead) ringwire.RingReply) (*Bucket, *aggregateFake) {
	t.Helper()
	fake := &aggregateFake{answer: answer}
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		if frame.Op == hoarddbwire.OpRingAdmin {
			request, err := ringwire.DecodeRingAdmin(frame.Payload)
			if err != nil {
				t.Error(err)
				return
			}
			adminReplyFrame(t, conn, frame, ringwire.RingAdminReply{Cmd: request.Cmd, BucketID: 41, State: "active", DeclVersion: 2, SchemaVersionSeen: 2,
				Fields: []ringwire.RingAdminReplyField{{ID: 1, Name: "_id_", Type: "string"}, {ID: 2, Name: "Name", Type: "string"}, {ID: 5, Name: "Purchases", Type: "fifoStore"}}})
			return
		}
		request, err := ringwire.DecodeRingKeyed(frame.Payload)
		if err != nil || request.Read == nil {
			conn.refuse(frame, ringwire.CodeInvalidArgument, "the fake server could not read the request as a keyed read")
			return
		}
		fake.lock.Lock()
		fake.reads, fake.raw = append(fake.reads, *request.Read), append(fake.raw, frame.Payload)
		fake.lock.Unlock()
		payload, err := ringwire.EncodeRingReply(fake.answer(*request.Read))
		if err != nil {
			conn.refuse(frame, ringwire.CodeInvalidArgument, err.Error())
			return
		}
		conn.reply(frame, payload)
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	closeAtCleanup(t, client)
	return client.Bucket("app", "User"), fake
}

func sumReply(t *testing.T, sum any, scanned int32) ringwire.RingReply {
	t.Helper()
	found := true
	return ringwire.RingReply{Found: &found, Aggregate: mustMarshal(t, bson.D{{Key: "sum", Value: sum}}), Scanned: &scanned}
}

// A bucket-wide aggregate names no document: the request carries the 0x00 marker where the id
// goes, the store field's id from the bucket's header, and the filter as one BSON document.
func TestBucketAggregateAllSendsMarkerAndFilter(t *testing.T) {
	users, fake := aggregateClient(t, func(ringwire.RingRead) ringwire.RingReply { return sumReply(t, int64(4200), 7) })
	ctx := testContext(t)
	oslo := bson.D{{Key: "City", Value: "Oslo"}}
	cursor := []byte{0x50, 'p', 'e', 'n', 0, 0}

	rows := []struct {
		name      string
		call      func() error
		kind      uint8
		field, by string
		filter    bson.D
		limit     uint16
		after     []byte
	}{
		{"AggregateAll sum", func() error {
			_, err := users.AggregateAll(ctx, "Purchases", AggregateQuery{Kind: "sum", Field: "Cents", Filter: oslo})
			return err
		}, ringwire.AggregateReadBucketSum, "Cents", "", oslo, 0, nil},
		{"SumAll, no filter", func() error { _, err := users.SumAll(ctx, "Purchases", "Cents", nil); return err },
			ringwire.AggregateReadBucketSum, "Cents", "", nil, 0, nil},
		{"SumAll, a filter", func() error { _, err := users.SumAll(ctx, "Purchases", "Cents", oslo); return err },
			ringwire.AggregateReadBucketSum, "Cents", "", oslo, 0, nil},
		{"SumByAll", func() error { _, err := users.SumByAll(ctx, "Purchases", "Cents", "sku", oslo, 25, cursor); return err },
			ringwire.AggregateReadBucketSumBy, "Cents", "sku", oslo, 25, cursor},
		{"CountByAll", func() error { _, err := users.CountByAll(ctx, "Purchases", "sku", nil, 1000, nil); return err },
			ringwire.AggregateReadBucketCountBy, "", "sku", nil, 1000, nil},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			if err := row.call(); err != nil {
				t.Fatal(err)
			}
			read, raw := fake.sent(t)
			if read.Class != ringwire.RingClassAggregate || read.EncID != nil {
				t.Fatalf("class 0x%02x with document id %x; want an aggregate read (0x8B) with no document id", read.Class, read.EncID)
			}
			if marker := raw[ringwire.RingPrologueLen+1+ringwire.HeaderLen]; marker != 0x00 {
				t.Errorf("the byte after the header is 0x%02x, want the 0x00 marker", marker)
			}
			if read.BucketID != 41 || read.FieldID != 5 {
				t.Errorf("bucket id %d and field id %d; want 41 and 5, the header's ids of User.Purchases", read.BucketID, read.FieldID)
			}
			aggregate := read.Aggregate
			if aggregate.Kind != row.kind || aggregate.Field != row.field || aggregate.By != row.by {
				t.Errorf("kind %d, field %q, by %q; want %d, %q, %q", aggregate.Kind, aggregate.Field, aggregate.By, row.kind, row.field, row.by)
			}
			var wantFilter []byte
			if row.filter != nil {
				wantFilter = mustMarshal(t, row.filter)
			}
			if !bytes.Equal(aggregate.Filter, wantFilter) {
				t.Errorf("filter %x, want %x", aggregate.Filter, wantFilter)
			}
			if read.Limit != row.limit || !bytes.Equal(read.After, row.after) {
				t.Errorf("limit %d and cursor %x; want %d and %x", read.Limit, read.After, row.limit, row.after)
			}
		})
	}

	// What the driver refuses before a frame is written.
	refused := []struct {
		name string
		call func() error
		want string
	}{
		{"describe", func() error {
			_, err := users.AggregateAll(ctx, "Purchases", AggregateQuery{Kind: "describe"})
			return err
		}, "sum, sum by or count by"},
		{"limit 1001", func() error { _, err := users.CountByAll(ctx, "Purchases", "sku", nil, 1001, nil); return err }, "0 (the default 100) to 1000"},
		{"a negative limit", func() error { _, err := users.SumByAll(ctx, "Purchases", "Cents", "sku", nil, -1, nil); return err }, "0 (the default 100) to 1000"},
		{"a filter that is not a document", func() error { _, err := users.SumAll(ctx, "Purchases", "Cents", "Oslo"); return err }, "filter"},
		{"a scalar field", func() error { _, err := users.SumAll(ctx, "Name", "Cents", nil); return err }, "Name"},
	}
	for _, row := range refused {
		if err := row.call(); err == nil || !strings.Contains(err.Error(), row.want) {
			t.Errorf("%s: answered %v, want an error containing %q", row.name, err, row.want)
		}
	}
	fake.lock.Lock()
	defer fake.lock.Unlock()
	if len(fake.reads) != 0 {
		t.Errorf("%d keyed reads were sent for calls the driver refuses itself", len(fake.reads))
	}
}

// The reply's scanned is how many elements the server read, and a by form pages with more and
// cursor as a document aggregate does.
func TestBucketAggregateAllDecodesScannedAndPages(t *testing.T) {
	pen := []byte{0x50, 'p', 'e', 'n', 0, 0}
	found := true
	users, fake := aggregateClient(t, func(read ringwire.RingRead) ringwire.RingReply {
		switch {
		case read.Aggregate.Kind == ringwire.AggregateReadBucketSum && read.Aggregate.Field == "Grams":
			return sumReply(t, 2.5, 3)
		case read.Aggregate.Kind == ringwire.AggregateReadBucketSum:
			return sumReply(t, int64(4200), 7)
		case len(read.After) == 0:
			scanned := int32(9)
			return ringwire.RingReply{Found: &found, More: true, Cursor: pen, Scanned: &scanned, Aggregate: mustMarshal(t, bson.D{{Key: "values", Value: bson.A{
				bson.D{{Key: "by", Value: "book"}, {Key: "sum", Value: int64(2500)}, {Key: "n", Value: int64(2)}},
				bson.D{{Key: "by", Value: "pen"}, {Key: "sum", Value: int64(150)}, {Key: "n", Value: int64(1)}}}}})}
		default:
			scanned := int32(9)
			return ringwire.RingReply{Found: &found, Scanned: &scanned, Aggregate: mustMarshal(t, bson.D{{Key: "values", Value: bson.A{
				bson.D{{Key: "by", Value: "tea"}, {Key: "sum", Value: int64(900)}, {Key: "n", Value: int64(3)}}}}})}
		}
	})
	ctx := testContext(t)

	page, err := users.AggregateAll(ctx, "Purchases", AggregateQuery{Kind: "sum", Field: "Cents"})
	if err != nil {
		t.Fatal(err)
	}
	if page.Scanned != 7 || page.More || len(page.Cursor) != 0 {
		t.Errorf("scanned %d, more %v, cursor %x; want 7 scanned and no further page", page.Scanned, page.More, page.Cursor)
	}
	if sum, ok := page.Document.Lookup("sum").Int64OK(); !ok || sum != 4200 {
		t.Errorf("the document is %s, want {sum: 4200}", page.Document)
	}
	fake.sent(t)

	whole, err := users.SumAll(ctx, "Purchases", "Cents", nil)
	if err != nil || whole.IsFloat || whole.Int != 4200 {
		t.Errorf("SumAll answered %+v, %v; want the int64 4200", whole, err)
	}
	fake.sent(t)
	real, err := users.SumAll(ctx, "Purchases", "Grams", nil)
	if err != nil || !real.IsFloat || real.Float != 2.5 {
		t.Errorf("SumAll of a field that holds a double answered %+v, %v; want the float64 2.5", real, err)
	}
	fake.sent(t)

	first, err := users.SumByAll(ctx, "Purchases", "Cents", "sku", nil, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !first.More || !bytes.Equal(first.Cursor, pen) || first.Scanned != 9 {
		t.Fatalf("first page: more %v, cursor %x, scanned %d; want more, the cursor %x and 9 scanned", first.More, first.Cursor, first.Scanned, pen)
	}
	fake.sent(t)
	second, err := users.SumByAll(ctx, "Purchases", "Cents", "sku", nil, 2, first.Cursor)
	if err != nil {
		t.Fatal(err)
	}
	if second.More || len(second.Cursor) != 0 || second.Scanned != 9 {
		t.Errorf("second page: more %v, cursor %x, scanned %d; want the last page with 9 scanned", second.More, second.Cursor, second.Scanned)
	}
	if read, _ := fake.sent(t); !bytes.Equal(read.After, pen) {
		t.Errorf("the second page was asked after %x, want the first page's cursor %x", read.After, pen)
	}
}

// A document aggregate is sent as before: its document id, no marker, no filter and the larger
// page; a filter given to it is refused before a frame is written.
func TestDocumentAggregateStillUsesEncID(t *testing.T) {
	users, fake := aggregateClient(t, func(ringwire.RingRead) ringwire.RingReply {
		return ringwire.RingReply{Aggregate: mustMarshal(t, bson.D{{Key: "sum", Value: int64(5)}})}
	})
	ctx := testContext(t)
	ada, err := hoarddbwire.EncodeStringID("ada")
	if err != nil {
		t.Fatal(err)
	}

	page, err := users.Aggregate(ctx, "ada", "Purchases", AggregateQuery{Kind: "sum by", Field: "Cents", By: "sku", Limit: 10000})
	if err != nil {
		t.Fatal(err)
	}
	if page.Scanned != 0 {
		t.Errorf("a maintained aggregate scans nothing and Scanned is %d", page.Scanned)
	}
	read, raw := fake.sent(t)
	if !bytes.Equal(read.EncID, ada) || read.Aggregate.Kind != ringwire.AggregateReadSumBy || read.Aggregate.Filter != nil || read.Limit != 10000 {
		t.Errorf("sent id %x, kind %d, filter %x, limit %d; want the id of ada, kind 2, no filter and limit 10000", read.EncID, read.Aggregate.Kind, read.Aggregate.Filter, read.Limit)
	}
	if !bytes.Equal(raw[ringwire.RingPrologueLen+1+ringwire.HeaderLen:][:len(ada)], ada) {
		t.Errorf("the document id does not follow the header: %x", raw)
	}
	if _, err := users.Sum(ctx, "ada", "Purchases", "Cents"); err != nil {
		t.Fatal(err)
	}
	if read, _ := fake.sent(t); !bytes.Equal(read.EncID, ada) || read.Aggregate.Kind != ringwire.AggregateReadSum {
		t.Errorf("Sum sent id %x and kind %d; want the id of ada and kind 1", read.EncID, read.Aggregate.Kind)
	}

	_, err = users.Aggregate(ctx, "ada", "Purchases", AggregateQuery{Kind: "sum", Field: "Cents", Filter: bson.D{{Key: "City", Value: "Oslo"}}})
	if err == nil || !strings.Contains(err.Error(), "AggregateAll") {
		t.Errorf("a document aggregate with a filter answered %v, want a refusal that names AggregateAll", err)
	}
	fake.lock.Lock()
	defer fake.lock.Unlock()
	if len(fake.reads) != 0 {
		t.Errorf("a document aggregate with a filter was sent")
	}
}

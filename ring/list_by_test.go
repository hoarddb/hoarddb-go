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
	"reflect"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
)

// TestListSendsByRangeAndReverse: a List by an index sends the bytes of the vector row, and a Count by one too.
func TestListSendsByRangeAndReverse(t *testing.T) {
	var page EntryPage
	checkAdminExchange(t, "ring list: by a global index, a range, in reverse, one page", func(ctx context.Context, client *Client) error {
		var err error
		page, err = client.Bucket("social", "Follow").List(ctx, bson.D{{Key: "To", Value: "u1"}}, PageRequest{
			Limit: 1, By: "FollowersOf", Range: &Range{Field: "At", From: int64(1), To: int64(9)}, Reverse: true})
		return err
	})
	if len(page.Entries) != 1 || page.Entries[0].ID != "f1" || !page.More || len(page.Cursor) == 0 {
		t.Errorf("the page is %+v, want f1, more and a cursor", page)
	}
	var total int64
	checkAdminExchange(t, "ring count: by a global index", func(ctx context.Context, client *Client) error {
		var err error
		total, err = client.Bucket("social", "Follow").CountByIndex(ctx, bson.D{{Key: "To", Value: "u1"}}, "FollowersOf", nil)
		return err
	})
	if total != 2 {
		t.Errorf("CountByIndex = %d, want 2", total)
	}
}

// TestListByAnIndexSaysWhatItFiltered: the page names the filter's fields the index did not bound, a range takes
// an open end or a prefix, and a mistake the codec can see is refused before a frame is sent.
func TestListByAnIndexSaysWhatItFiltered(t *testing.T) {
	sent := make(chan ringwire.RingListRequest, 1)
	server := startFakeServer(t, func(conn *fakeConn, frame hoarddbwire.Frame) {
		request, err := ringwire.DecodeRingList(frame.Payload)
		if err != nil {
			t.Errorf("the driver sent a list no server takes: %v", err)
		}
		sent <- request
		payload, err := ringwire.EncodeRingReply(ringwire.RingReply{FilteredAfterIndex: []string{"Note"}})
		if err != nil {
			t.Error(err)
		}
		conn.reply(frame, payload)
	})
	client, err := Dial(testContext(t), server.options())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	posts := client.Bucket("app", "Post")

	page, err := posts.List(testContext(t), nil, PageRequest{By: "ByAuthor", Range: &Range{Field: "Author", Prefix: "a"}})
	if err != nil || !reflect.DeepEqual(page.FilteredAfterIndex, []string{"Note"}) {
		t.Errorf("the page says %q was filtered after the index, %v; want Note", page.FilteredAfterIndex, err)
	}
	if request := <-sent; !reflect.DeepEqual(request.Range, &ringwire.RangeBound{Field: "Author", Prefix: "a"}) || request.Reverse {
		t.Errorf("a prefix went out as %+v, reverse %v", request.Range, request.Reverse)
	}
	if _, err := posts.List(testContext(t), nil, PageRequest{By: "ByAuthor", Range: &Range{Field: "Author", To: "b"}}); err != nil {
		t.Fatal(err)
	}
	if request := <-sent; !request.Range.From.IsZero() || !bytes.Equal(request.Range.To.Value, []byte{2, 0, 0, 0, 'b', 0}) {
		t.Errorf("a range with one end went out as %+v", request.Range)
	}
	var malformed *ringwire.Error
	var refused *Error
	if _, err := posts.List(testContext(t), nil, PageRequest{Reverse: true}); !errors.As(err, &malformed) || malformed.Code != ringwire.CodeInvalidArgument || !strings.Contains(err.Error(), "names none with by") {
		t.Errorf("Reverse with no By answers %v, want INVALID_ARGUMENT that names by", err)
	}
	if _, err := posts.CountByIndex(testContext(t), nil, "ByAuthor", &Range{Field: "Author", From: make(chan int)}); !errors.As(err, &refused) || refused.Code != ringwire.CodeInvalidArgument || !strings.Contains(err.Error(), "Author") {
		t.Errorf("a range end that is no BSON value answers %v, want INVALID_ARGUMENT that names the field", err)
	}
	if len(sent) != 0 {
		t.Error("a refused read was sent")
	}
}

// TestDescribeSaysHowFarAnOrderedIndexIs: a building index says how many slots are built.
func TestDescribeSaysHowFarAnOrderedIndexIs(t *testing.T) {
	var got BucketInfo
	checkAdminExchange(t, "ring admin: describe a bucket whose ordered index is building", func(ctx context.Context, client *Client) error {
		var err error
		got, err = client.DescribeBucket(ctx, "app", "Member")
		return err
	})
	if len(got.Indexes) != 1 || got.Indexes[0].State != "building" || got.Indexes[0].Built != 4096 {
		t.Errorf("the indexes are %+v, want ByCity building with 4096 slots", got.Indexes)
	}
}

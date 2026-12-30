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

package hoarddb_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"

	"github.com/hoarddb/hoarddb-go/hoarddbwire"
	"github.com/hoarddb/hoarddb-go/internal/servertest"
	"github.com/hoarddb/hoarddb-go/ring"
)

// TestAnIndexedBucketIsReadAndWritten: a bucket with an index is described, read, written, updated and
// dumped like any other. The declarations are sent as raw documents, so the test holds the driver to what
// a server answers whoever declared the index, and not to what the driver itself can declare.
func TestAnIndexedBucketIsReadAndWritten(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	scene := &ringScene{ctx: ctx, server: servertest.Start(t, servertest.Options{Env: map[string]string{
		"HOARDDB_NODE_ID": "index-one",
	}})}
	client, err := ringDial(t, scene, scene.server.Password)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	if _, err := client.CreateDatabase(ctx, "app", 0); err != nil {
		t.Fatal(err)
	}
	field := func(name, word, index string) bson.D {
		declared := bson.D{{Key: "name", Value: name}, {Key: "type", Value: word}}
		if index != "" {
			declared = append(declared, bson.E{Key: "index", Value: index})
		}
		return declared
	}
	component := func(name string) bson.D { return bson.D{{Key: "field", Value: name}} }
	rawAdmin(t, scene, bson.D{{Key: "cmd", Value: "create_bucket"}, {Key: "database", Value: "app"}, {Key: "name", Value: "User"},
		{Key: "fields", Value: bson.A{field("Email", "string", "unique"), field("Age", "int", "indexed"), field("City", "string", "")}},
		{Key: "indexes", Value: bson.A{bson.D{{Key: "name", Value: "ByCity"}, {Key: "components", Value: bson.A{component("City"),
			append(component("Age"), bson.E{Key: "desc", Value: true})}}}}}})
	rawAdmin(t, scene, bson.D{{Key: "cmd", Value: "create_global_index"}, {Key: "database", Value: "app"}, {Key: "name", Value: "UsersByCity"},
		{Key: "kinds", Value: bson.A{bson.D{{Key: "bucket", Value: "User"}, {Key: "fields", Value: bson.A{"City"}}}}}})

	if _, err := client.DescribeBucket(ctx, "app", "User"); err != nil {
		t.Errorf("DescribeBucket of a bucket with indexes: %v", err)
	}
	users := client.Bucket("app", "User")
	if _, err := users.Insert(ctx, "ada", ring.Doc{"Email": "ada@example.com", "Age": int64(36), "City": "London"}); err != nil {
		t.Errorf("Insert into a bucket with indexes: %v", err)
	}
	if _, err := users.Update(ctx, "ada", ring.Update{Set: bson.D{{Key: "Age", Value: int64(37)}}}); err != nil {
		t.Errorf("Update in a bucket with indexes: %v", err)
	}
	if document, err := users.Get(ctx, "ada"); err != nil {
		t.Errorf("Get from a bucket with indexes: %v", err)
	} else if age := document.Lookup("Age").AsInt64(); age != 37 {
		t.Errorf("Get answers Age %d after the update; want 37", age)
	}
	snapshot, err := client.OpenDumpSnapshot(ctx, []string{"app"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = client.CloseDumpSnapshot(ctx, snapshot.ID) }()
	if page, err := users.Through(snapshot.ID).List(ctx, nil, ring.PageRequest{}); err != nil || len(page.Entries) != 1 {
		t.Errorf("a list through a dump snapshot of a bucket with indexes answers %d documents, %v; want 1", len(page.Entries), err)
	}
}

// TestIndexesAreDeclaredThroughTheDriver: the driver declares a unique field and an ordered index with a
// bucket, indexes a field that holds data and drops an index, and the server enforces what was declared.
func TestIndexesAreDeclaredThroughTheDriver(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	scene := &ringScene{ctx: ctx, server: servertest.Start(t, servertest.Options{Env: map[string]string{
		"HOARDDB_NODE_ID": "index-two",
	}})}
	client, err := ringDial(t, scene, scene.server.Password)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	if _, err := client.CreateDatabase(ctx, "app", 0); err != nil {
		t.Fatal(err)
	}
	byCity := []ring.IndexDecl{{Name: "ByCity", Components: []ring.IndexComponent{{Field: "City"}, {Field: "Age", Desc: true}}}}
	created, err := client.CreateBucketDeclared(ctx, "app", "User", ring.BucketDeclaration{Indexes: byCity, Fields: []ring.FieldDecl{
		{Name: "Email", Type: "string", Index: "unique"}, {Name: "Age", Type: "int"}, {Name: "City", Type: "string"}}})
	if err != nil {
		t.Fatalf("CreateBucketDeclared: %v", err)
	}
	if created.Fields[1].Index != "unique" || len(created.Indexes) != 1 || created.Indexes[0].Name != "ByCity" {
		t.Fatalf("the created bucket is %+v; want Email unique and the ordered index ByCity", created)
	}
	users := client.Bucket("app", "User")
	if _, err := users.Insert(ctx, "ada", ring.Doc{"Email": "ada@example.com", "Age": int64(36)}); err != nil {
		t.Fatal(err)
	}
	var refusal *ring.Error
	if _, err := users.Insert(ctx, "eve", ring.Doc{"Email": "ada@example.com"}); !errors.As(err, &refusal) || refusal.Code != ringwire.CodeDuplicateKey {
		t.Errorf("a second document with the same unique value answers %v; want DUPLICATE_KEY", err)
	}
	altered, err := client.AlterBucket(ctx, "app", "User", ring.AlterChange{AddIndex: []ring.IndexAdd{{Field: "Age"}}})
	if err != nil {
		t.Fatalf("AlterBucket indexing a field that holds data: %v", err)
	}
	for altered.Fields[2].IndexState != "" {
		if altered.Fields[2].IndexState != "building" || ctx.Err() != nil {
			t.Fatalf("the index on Age reads %+v; want it built", altered.Fields[2])
		}
		time.Sleep(50 * time.Millisecond)
		if altered, err = client.DescribeBucket(ctx, "app", "User"); err != nil {
			t.Fatal(err)
		}
	}
	if altered.Fields[2].Index != "indexed" {
		t.Errorf("Age reads %+v after the build; want index indexed", altered.Fields[2])
	}
	dropped, err := client.AlterBucket(ctx, "app", "User", ring.AlterChange{DropIndexes: []string{"Age"}})
	if err != nil || dropped.Fields[2].Index != "" {
		t.Errorf("AlterBucket dropping the index on Age answers %+v, %v; want no index", dropped.Fields[2], err)
	}
}

// TestLiveListByAnIndexPagesInOrderBothWays: a List by an ordered index of a real server answers in the index's
// order, forwards and backwards, a page at a time, bounded by a filter and a range; CountByIndex counts the same
// documents; and a refusal of the server reaches the caller with its code.
func TestLiveListByAnIndexPagesInOrderBothWays(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	scene := &ringScene{ctx: ctx, server: servertest.Start(t, servertest.Options{Env: map[string]string{
		"HOARDDB_NODE_ID": "index-three",
	}})}
	client, err := ringDial(t, scene, scene.server.Password)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	if _, err := client.CreateDatabase(ctx, "app", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := client.CreateBucketDeclared(ctx, "app", "Post", ring.BucketDeclaration{
		Indexes: []ring.IndexDecl{{Name: "ByAuthor", Components: []ring.IndexComponent{{Field: "Author"}, {Field: "Ts", Desc: true}}}},
		Fields:  []ring.FieldDecl{{Name: "Author", Type: "string"}, {Name: "Ts", Type: "int"}, {Name: "Note", Type: "string"}}}); err != nil {
		t.Fatal(err)
	}
	posts := client.Bucket("app", "Post")
	for id, doc := range map[string]ring.Doc{
		"a1": {"Author": "ada", "Ts": int64(1), "Note": "x"}, "a2": {"Author": "ada", "Ts": int64(2), "Note": "y"},
		"a3": {"Author": "ada", "Ts": int64(3), "Note": "x"}, "b9": {"Author": "bob", "Ts": int64(9), "Note": "x"},
		"no": {"Author": "ada", "Note": "x"},
	} {
		if _, err := posts.Insert(ctx, id, doc); err != nil {
			t.Fatal(err)
		}
	}
	ada, fromTwo := bson.D{{Key: "Author", Value: "ada"}}, &ring.Range{Field: "Ts", From: int64(2)}
	for _, tc := range []struct {
		name     string
		filter   any
		page     ring.PageRequest
		want     []string
		filtered []string
	}{
		{"the whole index", nil, ring.PageRequest{}, []string{"a3", "a2", "a1", "b9"}, nil},
		{"the whole index in reverse", nil, ring.PageRequest{Reverse: true}, []string{"b9", "a1", "a2", "a3"}, nil},
		{"one author", ada, ring.PageRequest{}, []string{"a3", "a2", "a1"}, nil},
		{"one author from a time", ada, ring.PageRequest{Range: fromTwo}, []string{"a3", "a2"}, nil},
		{"one author from a time in reverse", ada, ring.PageRequest{Range: fromTwo, Reverse: true}, []string{"a2", "a3"}, nil},
		{"a prefix", nil, ring.PageRequest{Range: &ring.Range{Field: "Author", Prefix: "b"}}, []string{"b9"}, nil},
		{"a field the index lacks", append(ada[:1:1], bson.E{Key: "Note", Value: "x"}), ring.PageRequest{}, []string{"a3", "a1"}, []string{"Note"}},
	} {
		tc.page.By, tc.page.Limit = "ByAuthor", 1
		var got []string
		for more := true; more; {
			page, err := posts.List(ctx, tc.filter, tc.page)
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			for _, entry := range page.Entries {
				got = append(got, entry.ID)
			}
			if !slices.Equal(page.FilteredAfterIndex, tc.filtered) {
				t.Errorf("%s: filtered after the index %q, want %q", tc.name, page.FilteredAfterIndex, tc.filtered)
			}
			if len(got) > len(tc.want) {
				break
			}
			more, tc.page.Cursor = page.More, page.Cursor
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
		if count, err := posts.CountByIndex(ctx, tc.filter, "ByAuthor", tc.page.Range); err != nil || count != int64(len(tc.want)) {
			t.Errorf("%s: CountByIndex = %d, %v; want %d", tc.name, count, err, len(tc.want))
		}
	}
	for want, page := range map[string]ring.PageRequest{
		"RANGE_NOT_NEXT":  {By: "ByAuthor", Range: &ring.Range{Field: "Ts", From: int64(1)}},
		"INDEX_NOT_FOUND": {By: "ByTime"},
	} {
		var refusal *ring.Error
		if _, err := posts.List(ctx, nil, page); !errors.As(err, &refusal) || refusal.Code != ringwire.CodeInvalidArgument || !strings.HasPrefix(refusal.Message, want) {
			t.Errorf("a list the server refuses answers %v, want INVALID_ARGUMENT %s", err, want)
		}
	}
}

// TestLiveListAndCountByAGlobalIndex: List and CountByIndex read one bucket at a time by an index two buckets of a
// real server share, a page at a time and both ways, and never answer the other bucket's documents. A read that
// gives no value for the index's first field is refused with a statement for the bucket it asked for.
func TestLiveListAndCountByAGlobalIndex(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	scene := &ringScene{ctx: ctx, server: servertest.Start(t, servertest.Options{Env: map[string]string{
		"HOARDDB_NODE_ID": "index-four",
	}})}
	client, err := ringDial(t, scene, scene.server.Password)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = client.Close() }()
	if _, err := client.CreateDatabase(ctx, "social", 0); err != nil {
		t.Fatal(err)
	}
	for bucket, value := range map[string]string{"Follow": "To", "Like": "Target"} {
		if _, err := client.CreateBucket(ctx, "social", bucket, []ring.FieldDecl{{Name: value, Type: "string"}, {Name: "At", Type: "int"}}); err != nil {
			t.Fatal(err)
		}
	}
	follows, likes := client.Bucket("social", "Follow"), client.Bucket("social", "Like")
	// Written before the create, which answers once they are indexed: a later write may answer before its entry is.
	for id, doc := range map[string]ring.Doc{
		"f1": {"To": "ada", "At": int64(1)}, "f2": {"To": "ada", "At": int64(2)}, "f3": {"To": "ada", "At": int64(3)}, "fb": {"To": "bob", "At": int64(9)},
	} {
		if _, err := follows.Insert(ctx, id, doc); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := likes.Insert(ctx, "l1", ring.Doc{"Target": "ada", "At": int64(5)}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.CreateGlobalIndex(ctx, "social", "FollowersOf", []ring.GlobalIndexKind{
		{Bucket: "Follow", Components: []ring.IndexComponent{{Field: "To"}, {Field: "At", Desc: true}}},
		{Bucket: "Like", Components: []ring.IndexComponent{{Field: "Target"}, {Field: "At", Desc: true}}},
	}); err != nil {
		t.Fatal(err)
	}
	toAda := bson.D{{Key: "To", Value: "ada"}}
	for _, tc := range []struct {
		name   string
		bucket *ring.Bucket
		filter bson.D
		page   ring.PageRequest
		want   []string
	}{
		{"one value", follows, toAda, ring.PageRequest{}, []string{"f3", "f2", "f1"}},
		{"one value in reverse", follows, toAda, ring.PageRequest{Reverse: true}, []string{"f1", "f2", "f3"}},
		{"one value from a time", follows, toAda, ring.PageRequest{Range: &ring.Range{Field: "At", From: int64(2)}}, []string{"f3", "f2"}},
		{"another value", follows, bson.D{{Key: "To", Value: "bob"}}, ring.PageRequest{}, []string{"fb"}},
		{"the other bucket", likes, bson.D{{Key: "Target", Value: "ada"}}, ring.PageRequest{}, []string{"l1"}},
		{"a value nothing has", follows, bson.D{{Key: "To", Value: "eve"}}, ring.PageRequest{}, nil},
	} {
		tc.page.By, tc.page.Limit = "FollowersOf", 1
		var got []string
		for more := true; more && len(got) <= len(tc.want); {
			page, err := tc.bucket.List(ctx, tc.filter, tc.page)
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			for _, entry := range page.Entries {
				got = append(got, entry.ID)
			}
			more, tc.page.Cursor = page.More, page.Cursor
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("%s: List answers %q, want %q", tc.name, got, tc.want)
		}
		if count, err := tc.bucket.CountByIndex(ctx, tc.filter, "FollowersOf", tc.page.Range); err != nil || count != int64(len(tc.want)) {
			t.Errorf("%s: CountByIndex = %d, %v; want %d", tc.name, count, err, len(tc.want))
		}
	}
	const quoted = `'db.Like.list({by: "FollowersOf", filter: {Target: <value>}})'`
	_, listErr := likes.List(ctx, nil, ring.PageRequest{By: "FollowersOf"})
	_, countErr := likes.CountByIndex(ctx, nil, "FollowersOf", nil)
	for call, err := range map[string]error{"List": listErr, "CountByIndex": countErr} {
		var refusal *ring.Error
		if !errors.As(err, &refusal) || refusal.Code != ringwire.CodeInvalidArgument || !strings.Contains(refusal.Message, quoted) {
			t.Errorf("%s with no value for the first field answers %v, want INVALID_ARGUMENT that quotes %s", call, err, quoted)
		}
	}
}

// rawAdmin sends one RING_ADMIN document as it is and fails the test when the server refuses it.
func rawAdmin(t *testing.T, scene *ringScene, command bson.D) {
	t.Helper()
	body, err := bson.Marshal(command)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := scene.server.Dial(scene.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	answer, err := conn.RoundTrip(scene.ctx, hoarddbwire.Frame{Op: hoarddbwire.OpRingAdmin, Payload: body})
	if err != nil {
		t.Fatalf("%v: %v", command[0].Value, err)
	}
	if answer.Op != hoarddbwire.OpRingReply {
		t.Fatalf("%v was refused: %q", command[0].Value, answer.Payload)
	}
}

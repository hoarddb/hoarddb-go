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
